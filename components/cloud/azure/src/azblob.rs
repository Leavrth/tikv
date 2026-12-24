// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    env, io,
    ops::Deref,
    str::FromStr,
    sync::{Arc, RwLock},
};

use async_trait::async_trait;
use azure_core::auth::{AccessToken, TokenCredential};
use azure_identity::{ClientSecretCredential, DefaultAzureCredential, EnvironmentCredential};
use azure_storage::{CloudLocation, ConnectionString, ConnectionStringBuilder, prelude::*};
use azure_storage_blobs::{blob::operations::PutBlockBlobBuilder, prelude::*};
use cloud::{
    blob::{
        BlobConfig, BlobObject, BlobStorage, BucketConf, DeletableStorage, IterableStorage,
        PutResource, StringNonEmpty, none_to_empty, read_to_end, unimplemented,
    },
    metrics::AZBLOB_UPLOAD_DURATION,
};
use futures::TryFutureExt;
use futures_util::{TryStreamExt, future::FutureExt, io::AsyncRead, stream, stream::StreamExt};
pub use kvproto::brpb::{AzureBlobStorage as InputConfig, AzureCustomerKey};
use oauth2::{ClientId, ClientSecret};
use tikv_util::{
    debug, defer,
    stream::{RetryError, retry},
    time::Instant,
};
use time::OffsetDateTime;
use tokio::{
    sync::Mutex,
    time::{Duration, timeout},
};

const ENV_CLIENT_ID: &str = "AZURE_CLIENT_ID";
const ENV_TENANT_ID: &str = "AZURE_TENANT_ID";
const ENV_CLIENT_SECRET: &str = "AZURE_CLIENT_SECRET";
const ENV_ACCOUNT_NAME: &str = "AZURE_STORAGE_ACCOUNT";
const ENV_SHARED_KEY: &str = "AZURE_STORAGE_KEY";
const ENV_FEDERATED_TOKEN_FILE: &str = "AZURE_FEDERATED_TOKEN_FILE";
const ENV_FEDERATED_TOKEN: &str = "AZURE_FEDERATED_TOKEN";
const ENV_AUTHORITY_HOST: &str = "AZURE_AUTHORITY_HOST";
const STORAGE_SCOPE: &str = "https://storage.azure.com/.default";

/// CredentialInfo saves the credential variables from the environment:
/// client_id:      $AZURE_CLIENT_ID,
/// tenant_id:      $AZURE_TENANT_ID,
/// client_secret:  $AZURE_CLIENT_SECRET,
#[derive(Clone, Debug)]
struct CredentialInfo {
    client_id: ClientId,
    tenant_id: String,
    client_secret: ClientSecret,
}

#[derive(Clone, Debug)]
struct EncryptionCustomer {
    encryption_key: String,
    encryption_key_sha256: String,
}

impl From<AzureCustomerKey> for EncryptionCustomer {
    fn from(value: AzureCustomerKey) -> Self {
        EncryptionCustomer {
            encryption_key: value.encryption_key,
            encryption_key_sha256: value.encryption_key_sha256,
        }
    }
}

impl From<EncryptionCustomer> for (String, String) {
    fn from(value: EncryptionCustomer) -> (String, String) {
        (value.encryption_key, value.encryption_key_sha256)
    }
}

#[derive(Clone)]
pub struct Config {
    bucket: BucketConf,

    account_name: Option<StringNonEmpty>,
    shared_key: Option<StringNonEmpty>,
    sas_token: Option<StringNonEmpty>,
    credential_info: Option<CredentialInfo>,
    env_account_name: Option<StringNonEmpty>,
    env_shared_key: Option<StringNonEmpty>,
    encryption_scope: Option<StringNonEmpty>,
    encryption_customer: Option<EncryptionCustomer>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("bucket", &self.bucket)
            .field("account_name", &self.account_name)
            .field("shared_key", &"?")
            .field("sas_token", &"?")
            .field("credential_info", &self.credential_info)
            .field("env_account_name", &self.env_account_name)
            .field("env_shared_key", &"?")
            .field("encryption_scope", &self.encryption_scope)
            .field("encryption_customer_key", &"?")
            .finish()
    }
}

impl Config {
    #[cfg(test)]
    pub fn default(bucket: BucketConf) -> Self {
        Self {
            bucket,
            account_name: None,
            shared_key: None,
            sas_token: None,
            credential_info: Self::load_credential_info(),
            env_account_name: Self::load_env_account_name(),
            env_shared_key: Self::load_env_shared_key(),
            encryption_scope: None,
            encryption_customer: None,
        }
    }

    fn load_credential_info() -> Option<CredentialInfo> {
        if let (Some(client_id), Some(tenant_id), Some(client_secret)) = (
            env::var(ENV_CLIENT_ID).ok(),
            env::var(ENV_TENANT_ID).ok(),
            env::var(ENV_CLIENT_SECRET).ok(),
        ) {
            if !(client_id.is_empty() || tenant_id.is_empty() || client_secret.is_empty()) {
                let client_id = ClientId::new(client_id);
                let client_secret = ClientSecret::new(client_secret);
                return Some(CredentialInfo {
                    client_id,
                    tenant_id,
                    client_secret,
                });
            }
        }
        None
    }

    fn load_env_account_name() -> Option<StringNonEmpty> {
        env::var(ENV_ACCOUNT_NAME)
            .ok()
            .and_then(StringNonEmpty::opt)
    }

    fn load_env_shared_key() -> Option<StringNonEmpty> {
        env::var(ENV_SHARED_KEY).ok().and_then(StringNonEmpty::opt)
    }

    pub fn from_input(input: InputConfig) -> io::Result<Config> {
        let bucket = BucketConf {
            endpoint: StringNonEmpty::opt(input.endpoint),
            bucket: StringNonEmpty::required_field(input.bucket, "bucket")?,
            prefix: StringNonEmpty::opt(input.prefix),
            storage_class: StringNonEmpty::opt(input.storage_class),
            region: None,
        };

        let encryption_customer = input
            .encryption_key
            .into_option()
            .map(EncryptionCustomer::from);

        Ok(Config {
            bucket,
            account_name: StringNonEmpty::opt(input.account_name),
            shared_key: StringNonEmpty::opt(input.shared_key),
            sas_token: StringNonEmpty::opt(input.access_sig),
            credential_info: Self::load_credential_info(),
            env_account_name: Self::load_env_account_name(),
            env_shared_key: Self::load_env_shared_key(),
            encryption_scope: StringNonEmpty::opt(input.encryption_scope),
            encryption_customer,
        })
    }

    pub fn get_account_name(&self) -> io::Result<String> {
        if let Some(account_name) = self.account_name.as_ref() {
            Ok(account_name.to_string())
        } else if let Some(account_name) = self.env_account_name.as_ref() {
            Ok(account_name.to_string())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "account name cannot be empty to access azure blob storage",
            ))
        }
    }

    pub fn parse_plaintext_account_url(&self) -> Option<String> {
        if let (Some(account_name), Some(shared_key)) = (
            self.account_name
                .as_ref()
                .or(self.env_account_name.as_ref()),
            self.shared_key.as_ref(),
        ) {
            let blob_endpoint = match self.bucket.endpoint.as_ref() {
                Some(s) => s.to_string(),
                None => format!("https://{}.blob.core.windows.net", account_name),
            };
            Some(
                ConnectionStringBuilder::new()
                    .account_name(account_name)
                    .account_key(shared_key)
                    .blob_endpoint(&blob_endpoint)
                    .build(),
            )
        } else {
            None
        }
    }

    pub fn parse_env_plaintext_account_url(&self) -> Option<String> {
        if let (Some(account_name), Some(shared_key)) =
            (self.env_account_name.as_ref(), self.env_shared_key.as_ref())
        {
            let blob_endpoint = match self.bucket.endpoint.as_ref() {
                Some(s) => s.to_string(),
                None => format!("https://{}.blob.core.windows.net", account_name),
            };
            Some(
                ConnectionStringBuilder::new()
                    .account_name(account_name)
                    .account_key(shared_key)
                    .blob_endpoint(&blob_endpoint)
                    .build(),
            )
        } else {
            None
        }
    }
}

impl BlobConfig for Config {
    fn name(&self) -> &'static str {
        STORAGE_NAME
    }

    fn url(&self) -> io::Result<url::Url> {
        self.bucket
            .url("azure")
            .map_err(|s| io::Error::other(format!("error creating bucket url: {}", s)))
    }
}

enum RequestError {
    InvalidInput(Box<dyn std::error::Error + Send + Sync>, String),
    TimeOut(String),
}

impl From<RequestError> for io::Error {
    fn from(err: RequestError) -> Self {
        match err {
            RequestError::InvalidInput(e, tag) => {
                let message = e
                    .downcast_ref::<azure_core::Error>()
                    .and_then(credential_error_message)
                    .unwrap_or_else(|| format!("{e:?}"));
                Self::new(io::ErrorKind::InvalidInput, format!("{tag}: {message}"))
            }
            RequestError::TimeOut(msg) => Self::new(io::ErrorKind::TimedOut, msg),
        }
    }
}

impl RetryError for RequestError {
    fn is_retryable(&self) -> bool {
        matches!(self, Self::TimeOut(_))
    }
}

fn credential_error_message(error: &azure_core::Error) -> Option<String> {
    use azure_core::error::ErrorKind;

    if !matches!(error.kind(), ErrorKind::Credential) {
        return None;
    }

    // The SDK's retry policy hides the cause. Only expose typed diagnostics,
    // since the full error chain can contain credentials or response bodies.
    const MESSAGE: &str = "failed to obtain Azure access token";
    let mut cause = std::error::Error::source(error);
    while let Some(err) = cause {
        if let Some(io) = err.downcast_ref::<io::Error>() {
            return Some(format!("{MESSAGE} (I/O error {:?})", io.kind()));
        }
        if let Some(ErrorKind::HttpResponse { status, .. }) = err
            .downcast_ref::<azure_core::Error>()
            .map(azure_core::Error::kind)
        {
            return Some(format!("{MESSAGE} (HTTP {status})"));
        }
        cause = err.source();
    }
    Some(MESSAGE.to_owned())
}

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(900);

/// A helper for uploading a large file to Azure storage.
struct AzureUploader {
    client_builder: Arc<dyn ContainerBuilder>,
    name: String,

    storage_class: Option<AccessTier>,
    encryption_scope: Option<StringNonEmpty>,
    encryption_customer: Option<EncryptionCustomer>,
}

impl AzureUploader {
    /// Creates a new uploader with a given target location and upload
    /// configuration.
    fn new(client_builder: Arc<dyn ContainerBuilder>, config: &Config, name: String) -> Self {
        AzureUploader {
            client_builder,
            name,

            storage_class: Self::parse_storage_class(none_to_empty(
                config.bucket.storage_class.clone(),
            )),
            encryption_scope: config.encryption_scope.clone(),
            encryption_customer: config.encryption_customer.clone(),
        }
    }

    fn parse_storage_class(storage_class: String) -> Option<AccessTier> {
        AccessTier::from_str(storage_class.as_str()).ok()
    }

    /// Executes the upload process.
    async fn run(
        self,
        reader: &mut (dyn AsyncRead + Unpin + Send),
        est_len: u64,
    ) -> io::Result<()> {
        // upload the entire data.
        let begin = Instant::now_coarse();
        defer! {
            AZBLOB_UPLOAD_DURATION.observe(begin.saturating_elapsed().as_secs_f64())
        }
        let mut data = Vec::with_capacity(est_len as usize);
        read_to_end(reader, &mut data).await?;
        retry(|| self.upload(&data)).await?;
        Ok(())
    }

    /// Uploads a file atomically.
    ///
    /// This should be used only when the data is known to be short, and thus
    /// relatively cheap to retry the entire upload.
    async fn upload(&self, data: &[u8]) -> Result<(), RequestError> {
        let res = timeout(Self::get_timeout(), async {
            let builder = self
                .client_builder
                .get_client()
                .await
                .map_err(|e| e.to_string())?
                .blob_client(&self.name)
                .put_block_blob(data.to_vec());

            let builder = self.adjust_put_builder(builder);

            builder.await?;
            Ok(())
        })
        .await;
        match res {
            Ok(res) => match res {
                Ok(_) => Ok(()),
                Err(err) => Err(RequestError::InvalidInput(
                    err,
                    "upload block failed".to_owned(),
                )),
            },
            Err(_) => Err(RequestError::TimeOut(
                "timeout after 15mins for complete in azure storage".to_owned(),
            )),
        }
    }

    #[inline]
    fn adjust_put_builder(&self, builder: PutBlockBlobBuilder) -> PutBlockBlobBuilder {
        // the encryption scope and the access tier can not be both in the HTTP headers
        if let Some(scope) = &self.encryption_scope {
            return builder.encryption_scope(scope.deref().clone());
        }

        // the encryption customer provided key and the access tier can not be both in
        // the HTTP headers
        if let Some(key) = &self.encryption_customer {
            return builder.encryption_key::<(String, String)>(key.clone().into());
        }

        if let Some(tier) = self.storage_class {
            return builder.access_tier(tier);
        }

        builder
    }

    fn get_timeout() -> Duration {
        CONNECTION_TIMEOUT
    }
}

// if use azure ad to access the azure blob,
// it need to update the token at regular intervals,
// so wrap the client builder
#[async_trait]
trait ContainerBuilder: 'static + Send + Sync {
    async fn get_client(&self) -> io::Result<Arc<ContainerClient>>;
}

/// Load the container client by the default behavior of the Azure SDK.
///
/// Also see [`DefaultAzureCredential`].
struct DefaultContainerBuilder {
    config: Config,
    cred: Arc<DefaultAzureCredential>,
}

impl DefaultContainerBuilder {
    fn new(config: Config) -> Self {
        Self {
            config,
            cred: Arc::<DefaultAzureCredential>::default(),
        }
    }
}

#[async_trait]
impl ContainerBuilder for DefaultContainerBuilder {
    async fn get_client(&self) -> io::Result<Arc<ContainerClient>> {
        let account_name = self.config.get_account_name()?;
        let bucket = (*self.config.bucket.bucket).to_owned();

        let token_resource = format!("https://{}.blob.core.windows.net", &account_name);
        let scopes = vec![&token_resource as &str];
        let token = self
            .cred
            .get_token(&scopes)
            .await
            .map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("failed to get token from Azure AD, err: {:?}", e),
                )
            })?
            .token;

        let client = BlobServiceClient::new(
            account_name,
            StorageCredentials::bearer_token(token.secret().to_string()),
        )
        .container_client(bucket);
        Ok(Arc::new(client))
    }
}

struct FixedContainerBuilder {
    container_client: Arc<ContainerClient>,
}

#[async_trait]
impl ContainerBuilder for FixedContainerBuilder {
    async fn get_client(&self) -> io::Result<Arc<ContainerClient>> {
        Ok(self.container_client.clone())
    }
}

// azure_storage 0.18 passes the storage resource URL, but the federated
// OAuth2 flow forwards its scope verbatim and requires the .default suffix.
#[derive(Debug)]
struct StorageWorkloadIdentity(EnvironmentCredential);

#[async_trait]
impl TokenCredential for StorageWorkloadIdentity {
    async fn get_token(&self, _scopes: &[&str]) -> azure_core::Result<AccessToken> {
        self.0.get_token(&[STORAGE_SCOPE]).await
    }

    async fn clear_cache(&self) -> azure_core::Result<()> {
        self.0.clear_cache().await
    }
}

impl StorageWorkloadIdentity {
    fn client_builder(self, account: String, endpoint: Option<&StringNonEmpty>) -> ClientBuilder {
        let location = match endpoint {
            Some(uri) => CloudLocation::Custom {
                account,
                uri: uri.to_string(),
            },
            None => CloudLocation::Public { account },
        };
        ClientBuilder::with_location(
            location,
            StorageCredentials::token_credential(Arc::new(self)),
        )
    }
}

type TokenCacheType = Arc<RwLock<Option<(AccessToken, Arc<ContainerClient>)>>>;
struct TokenCredContainerBuilder {
    account_name: String,
    container_name: String,
    token_resource: String,
    token_cred: Arc<ClientSecretCredential>,
    token_cache: TokenCacheType,

    modify_place: Arc<Mutex<bool>>,
}

impl TokenCredContainerBuilder {
    fn new(
        account_name: String,
        container_name: String,
        token_resource: String,
        token_cred: Arc<ClientSecretCredential>,
    ) -> Self {
        Self {
            account_name,
            container_name,
            token_resource,
            token_cred,
            token_cache: Arc::new(RwLock::new(None)),

            modify_place: Arc::new(Mutex::new(true)),
        }
    }
}

// if the token only has 5 minutes left.
// Threads will try to modify it without blocked: try_lock
// The thread doesn't get the lock will continue to use the token.
const TOKEN_UPDATE_LEFT_TIME_MINS: i64 = 5;
// if the token only has 2 minutes left.
// Threads will try to modify it with blocked: lock
const TOKEN_EXPIRE_LEFT_TIME_MINS: i64 = 2;

#[async_trait]
impl ContainerBuilder for TokenCredContainerBuilder {
    async fn get_client(&self) -> io::Result<Arc<ContainerClient>> {
        // only the thread get the modify_lock can update the token,
        // so that this thread can get the token before lock wirte-lock
        // avoid to block other threads too much time.
        let mut modify_lock = None;
        {
            let token_response = self.token_cache.read().unwrap();
            if let Some(ref t) = *token_response {
                let interval = (t.0.expires_on - OffsetDateTime::now_utc()).whole_minutes();
                // keep token updated 5 minutes before it expires
                if interval > TOKEN_UPDATE_LEFT_TIME_MINS {
                    return Ok(t.1.clone());
                }

                if interval > TOKEN_EXPIRE_LEFT_TIME_MINS {
                    // there still have time to use the token,
                    // and only need one thread to update token.
                    if let Ok(l) = self.modify_place.try_lock() {
                        modify_lock = Some(l);
                    } else {
                        // otherwise, continue to use the current token
                        return Ok(t.1.clone());
                    }
                }
            }
        } // release the read lock

        // give up getting the client from cache, try update it
        if modify_lock.is_none() {
            modify_lock = Some(self.modify_place.lock().await);
        }

        if let Some(_lock) = modify_lock {
            // check whether there is another thread already updates the token.
            {
                let token_response = self.token_cache.read().unwrap();
                if let Some(ref t) = *token_response {
                    let interval = (t.0.expires_on - OffsetDateTime::now_utc()).whole_minutes();
                    // token is already updated
                    if interval > TOKEN_UPDATE_LEFT_TIME_MINS {
                        return Ok(t.1.clone());
                    }
                }
            }
            // release read lock, the thread still have modify lock,
            // so no other threads can write the token_cache, so read lock is not blocked.
            let scopes = vec![&self.token_resource as &str];
            let token =
                self.token_cred.get_token(&scopes).await.map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidInput, format!("{:?}", &e))
                })?;
            let blob_service = BlobServiceClient::new(
                self.account_name.clone(),
                StorageCredentials::bearer_token(token.token.secret().to_string()),
            );
            let storage_client =
                Arc::new(blob_service.container_client(self.container_name.clone()));

            {
                let mut token_response = self.token_cache.write().unwrap();
                *token_response = Some((token, storage_client.clone()));
            }
            Ok(storage_client)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "failed to get either modify_lock or client",
            ))
        }
    }
}

const STORAGE_NAME: &str = "azure";

#[derive(Clone)]
pub struct AzureStorage {
    config: Config,
    client_builder: Arc<dyn ContainerBuilder>,
}

impl AzureStorage {
    pub fn from_input(input: InputConfig) -> io::Result<Self> {
        Self::new(Config::from_input(input)?)
    }

    /// Mock a dummpy AzureStorage with a shared key Config for
    /// testing by Azurite tool.
    ///
    /// This function should only be used for testing Blob with a
    /// local Azurite server.
    #[cfg(test)]
    #[allow(dead_code)]
    fn from_dummy_input(input: InputConfig) -> io::Result<Self> {
        let config = Config::from_input(input)?;
        let bucket = (*config.bucket.bucket).to_owned();
        Ok(AzureStorage {
            config,
            client_builder: Arc::new(FixedContainerBuilder {
                container_client: Arc::new(
                    ClientBuilder::emulator()
                        .blob_service_client()
                        .container_client(bucket),
                ),
            }),
        })
    }

    pub fn new(config: Config) -> io::Result<AzureStorage> {
        Self::check_config(&config)?;

        let account_name = config.get_account_name()?;
        let bucket = (*config.bucket.bucket).to_owned();
        // priority:
        //   explicit SAS > explicit shared key > env client secret > workload identity
        //   > env shared key > SDK default
        if let Some(sas_token) = config.sas_token.as_ref() {
            let token = sas_token.deref();
            let storage_credentials = StorageCredentials::sas_token(token).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid configurations for SAS token, err: {}", e),
                )
            })?;
            let container_client = Arc::new(
                BlobServiceClient::new(account_name, storage_credentials).container_client(bucket),
            );

            let client_builder = Arc::new(FixedContainerBuilder { container_client });
            Ok(AzureStorage {
                config,
                client_builder,
            })
        } else if let Some(connection_string) = config.parse_plaintext_account_url() {
            let storage_credentials = ConnectionString::new(&connection_string)
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid configurations for SharedKey, err: {}", e),
                    )
                })?
                .storage_credentials()
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid credentials for blob, err: {}", e),
                    )
                })?;
            let container_client = Arc::new(
                BlobServiceClient::new(account_name, storage_credentials).container_client(bucket),
            );

            let client_builder = Arc::new(FixedContainerBuilder { container_client });
            Ok(AzureStorage {
                config,
                client_builder,
            })
        } else if let Some(credential_info) = config.credential_info.as_ref() {
            let token_resource = format!("https://{}.blob.core.windows.net", &account_name);
            let cred = ClientSecretCredential::new(
                azure_core::new_http_client(),
                credential_info.client_id.to_string(),
                credential_info.client_secret.secret().clone(),
                credential_info.tenant_id.clone(),
                Default::default(),
            );

            let client_builder = Arc::new(TokenCredContainerBuilder::new(
                account_name,
                bucket,
                token_resource,
                Arc::new(cred),
            ));
            // get token later
            Ok(AzureStorage {
                config,
                client_builder,
            })
        } else if env::var_os(ENV_FEDERATED_TOKEN_FILE).is_some_and(|path| !path.is_empty()) {
            // A configured workload identity must not silently fall back to a key
            // or another identity if its configuration or token exchange fails.
            Self::validate_workload_identity()?;
            // The SDK authorizes each request, including subsequent ranges of a download.
            let container_client = StorageWorkloadIdentity(EnvironmentCredential::default())
                .client_builder(account_name, config.bucket.endpoint.as_ref())
                .container_client(bucket);
            let client_builder = Arc::new(FixedContainerBuilder {
                container_client: Arc::new(container_client),
            });
            Ok(AzureStorage {
                config,
                client_builder,
            })
        } else if let Some(connection_string) = config.parse_env_plaintext_account_url() {
            let storage_credentials = ConnectionString::new(&connection_string)
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invald configurations for SharedKey from ENV, err: {}", e),
                    )
                })?
                .storage_credentials()
                .map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid credentials for blob, err: {}", e),
                    )
                })?;
            let container_client = Arc::new(
                BlobServiceClient::new(account_name, storage_credentials).container_client(bucket),
            );

            let client_builder = Arc::new(FixedContainerBuilder { container_client });
            Ok(AzureStorage {
                config,
                client_builder,
            })
        } else {
            // When we cannot detect any user-specified configuration, fall back to the SDK
            // default.
            Ok(AzureStorage {
                config: config.clone(),
                client_builder: Arc::new(DefaultContainerBuilder::new(config)),
            })
        }
    }

    fn validate_workload_identity() -> io::Result<()> {
        let invalid = |msg| io::Error::new(io::ErrorKind::InvalidInput, msg);
        // EnvironmentCredential prefers an inline token over the projected file.
        // Reject ambiguous configuration so rotation cannot be silently disabled.
        if env::var_os(ENV_FEDERATED_TOKEN).is_some() {
            return Err(invalid(
                "cannot set both AZURE_FEDERATED_TOKEN and AZURE_FEDERATED_TOKEN_FILE",
            ));
        }
        if env::var(ENV_FEDERATED_TOKEN_FILE).is_err() {
            return Err(invalid("invalid AZURE_FEDERATED_TOKEN_FILE path"));
        }
        let tenant = env::var(ENV_TENANT_ID).unwrap_or_default();
        if tenant.is_empty()
            || !tenant
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-_".contains(&c))
        {
            return Err(invalid(
                "missing or invalid AZURE_TENANT_ID for workload identity",
            ));
        }
        if env::var(ENV_CLIENT_ID).unwrap_or_default().is_empty() {
            return Err(invalid("Azure workload identity requires AZURE_CLIENT_ID"));
        }
        if let Ok(host) = env::var(ENV_AUTHORITY_HOST) {
            let url =
                url::Url::parse(&host).map_err(|_| invalid("invalid AZURE_AUTHORITY_HOST"))?;
            if url.scheme() != "https" || url.host_str().is_none() {
                return Err(invalid("AZURE_AUTHORITY_HOST must use HTTPS"));
            }
        }
        Ok(())
    }

    fn check_config(config: &Config) -> io::Result<()> {
        if config.bucket.storage_class.is_some() {
            if config.encryption_scope.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    concat!(
                        "Set Blob Tier cannot be used with customer-provided scope. ",
                        "Please don't supply the access-tier when use encryption-scope."
                    ),
                ));
            }
            if config.encryption_customer.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    concat!(
                        "Set Blob Tier cannot be used with customer-provided key. ",
                        "Please don't supply the access-tier when use encryption-key."
                    ),
                ));
            }
        } else if config.encryption_scope.is_some() && config.encryption_customer.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                concat!(
                    "Undefined input: There are both encryption-scope and customer provided key. ",
                    "Please select only one to encrypt blobs."
                ),
            ));
        }
        Ok(())
    }

    fn maybe_prefix_key(&self, key: &str) -> String {
        if let Some(prefix) = &self.config.bucket.prefix {
            return format!("{}/{}", prefix.trim_end_matches('/'), key);
        }
        key.to_owned()
    }

    fn get_range(
        &self,
        name: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> cloud::blob::BlobStream<'_> {
        let name = self.maybe_prefix_key(name);
        debug!("read file from Azure storage"; "key" => %name);
        let t = async move {
            let blob_client = self.client_builder.get_client().await?.blob_client(name);

            let builder = if let Some(r) = range {
                blob_client.get().range(r)
            } else {
                blob_client.get()
            };

            let builder = if let Some(key) = &self.config.encryption_customer {
                builder.encryption_key::<(String, String)>(key.clone().into())
            } else {
                builder
            };

            let mut chunk: Vec<u8> = vec![];
            let mut stream = builder.into_stream();
            while let Some(value) = stream.next().await {
                let value = value?.data.collect().await?;
                chunk.extend(&value);
            }
            azure_core::Result::Ok(chunk)
        };
        let stream = stream::once(t.map_err(|e| {
            let message = credential_error_message(&e).unwrap_or_else(|| e.to_string());
            io::Error::new(io::ErrorKind::InvalidInput, message)
        }))
        .boxed()
        .into_async_read();
        Box::new(stream)
    }
}

#[async_trait]
impl BlobStorage for AzureStorage {
    fn config(&self) -> Box<dyn BlobConfig> {
        Box::new(self.config.clone()) as Box<dyn BlobConfig>
    }

    async fn put(
        &self,
        name: &str,
        mut reader: PutResource<'_>,
        content_length: u64,
    ) -> io::Result<()> {
        let name = self.maybe_prefix_key(name);
        debug!("save file to Azure storage"; "key" => %name);

        let uploader = AzureUploader::new(self.client_builder.clone(), &self.config, name);

        uploader.run(&mut reader, content_length).await
    }

    fn get(&self, name: &str) -> cloud::blob::BlobStream<'_> {
        self.get_range(name, None)
    }

    fn get_part(&self, name: &str, off: u64, len: u64) -> cloud::blob::BlobStream<'_> {
        self.get_range(name, Some(off..off + len))
    }
}

impl IterableStorage for AzureStorage {
    fn iter_prefix(
        &self,
        _prefix: &str,
    ) -> std::pin::Pin<
        Box<dyn futures::stream::Stream<Item = std::result::Result<BlobObject, io::Error>> + '_>,
    > {
        Box::pin(futures::future::err(unimplemented()).into_stream())
    }
}

impl DeletableStorage for AzureStorage {
    fn delete(&self, _name: &str) -> futures::prelude::future::LocalBoxFuture<'_, io::Result<()>> {
        Box::pin(futures::future::err(unimplemented()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use azure_core::{
        Body, HttpClient, Method, Request, Response, StatusCode,
        headers::{self, Headers},
    };
    use futures::AsyncReadExt;

    use super::*;

    #[derive(Debug, Default)]
    struct MockClient {
        assertions: std::sync::Mutex<Vec<String>>,
    }

    fn mock_blob_range(request: &Request) -> azure_core::Result<Response> {
        assert_eq!(
            request.url().as_str(),
            "https://blob.example.com/container/object"
        );
        let (range, authorization) = match request.headers().get_str(&headers::MS_RANGE)? {
            "bytes=0-0" => ("bytes 0-0/3", "Bearer short-lived"),
            "bytes=1-1" => ("bytes 1-1/3", "Bearer access-token"),
            "bytes=2-2" => ("bytes 2-2/3", "Bearer access-token"),
            range => panic!("unexpected range {range}"),
        };
        assert_eq!(
            request.headers().get_str(&headers::AUTHORIZATION)?,
            authorization
        );
        let date = "Sun, 06 Nov 1994 08:49:37 GMT";
        let mut headers = Headers::new();
        for (name, value) in [
            ("x-ms-creation-time", date),
            ("last-modified", date),
            ("date", date),
            ("content-length", "1"),
            ("content-range", range),
            ("etag", "test"),
            ("x-ms-blob-type", "BlockBlob"),
            ("x-ms-server-encrypted", "true"),
            ("x-ms-request-id", "00000000-0000-0000-0000-000000000000"),
        ] {
            headers.insert(name, value);
        }
        Ok(Response::new(
            StatusCode::PartialContent,
            headers,
            Box::pin(futures::stream::once(async { Ok("x".into()) })),
        ))
    }

    #[async_trait::async_trait]
    impl HttpClient for MockClient {
        async fn execute_request(&self, request: &Request) -> azure_core::Result<Response> {
            if request.method() == &Method::Get {
                return mock_blob_range(request);
            }
            assert_eq!(request.method(), &Method::Post);
            assert_eq!(
                request.url().as_str(),
                "https://login.example.com/tenant/oauth2/v2.0/token"
            );
            let Body::Bytes(body) = request.body() else {
                panic!("expected a form body");
            };
            let form: HashMap<_, _> = url::form_urlencoded::parse(body).into_owned().collect();
            assert_eq!(form["client_id"], "client");
            assert_eq!(form["scope"], "https://storage.azure.com/.default");
            assert_eq!(form["grant_type"], "client_credentials");
            assert_eq!(
                form["client_assertion_type"],
                "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
            );
            self.assertions
                .lock()
                .unwrap()
                .push(form["client_assertion"].clone());
            let (status, body) = if form["client_assertion"].is_empty() {
                (
                    StatusCode::Unauthorized,
                    r#"{"error":{"code":"invalid_client","message":"private response"}}"#,
                )
            } else if form["client_assertion"] == "first-assertion" {
                // Inside the SDK's refresh window, without waiting for wall time.
                (
                    StatusCode::Ok,
                    r#"{"access_token":"short-lived","expires_in":10,"ext_expires_in":10,"token_type":"Bearer"}"#,
                )
            } else {
                (
                    StatusCode::Ok,
                    r#"{"access_token":"access-token","expires_in":120,"ext_expires_in":120,"token_type":"Bearer"}"#,
                )
            };
            Ok(Response::new(
                status,
                Headers::new(),
                Box::pin(futures::stream::once(async move { Ok(body.into()) })),
            ))
        }
    }

    async fn check_upload_error(storage: &AzureStorage, read_error: &io::Error) {
        let body = PutResource(Box::new(futures::io::Cursor::new(b"test")));
        let err = storage.put("object", body, 4).await.unwrap_err();
        assert_eq!(err.kind(), read_error.kind());
        assert_eq!(
            err.to_string(),
            format!("upload block failed: {read_error}")
        );
    }

    // Called from the one test that owns the Azure environment variables.
    async fn check_workload_identity_rotation(token_file: &std::path::Path) {
        env::set_var(ENV_TENANT_ID, "tenant");
        env::set_var(ENV_CLIENT_ID, "client");
        env::set_var(ENV_AUTHORITY_HOST, "https://login.example.com/");
        let http = Arc::new(MockClient::default());
        let credential = EnvironmentCredential::new(http.clone(), Default::default());
        let endpoint = StringNonEmpty::static_str("https://blob.example.com");
        let client = StorageWorkloadIdentity(credential)
            .client_builder("account".to_owned(), Some(&endpoint))
            .transport(azure_core::TransportOptions::new(http.clone()))
            .container_client("container");
        let storage = AzureStorage {
            config: Config::default(BucketConf::default(StringNonEmpty::static_str("container"))),
            client_builder: Arc::new(FixedContainerBuilder {
                container_client: Arc::new(client),
            }),
        };
        let missing = storage
            .get("object")
            .read_to_end(&mut Vec::new())
            .await
            .unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            missing.to_string(),
            "failed to obtain Azure access token (I/O error NotFound)"
        );
        check_upload_error(&storage, &missing).await;
        assert!(http.assertions.lock().unwrap().is_empty());
        std::fs::write(token_file, "").unwrap();
        let denied = storage
            .get_part("object", 0, 1)
            .read_to_end(&mut Vec::new())
            .await
            .unwrap_err();
        assert_eq!(denied.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            denied.to_string(),
            "failed to obtain Azure access token (HTTP 401)"
        );
        check_upload_error(&storage, &denied).await;

        // One download spans a refresh. Its third request must reuse the new
        // token even though only two minutes remain and the file is gone.
        std::fs::write(token_file, "first-assertion").unwrap();
        let client = storage.client_builder.get_client().await.unwrap();
        let mut download = client
            .blob_client("object")
            .get()
            .chunk_size(1u64)
            .into_stream();
        for i in 0..3 {
            let page = download.next().await.unwrap().unwrap();
            assert_eq!(page.data.collect().await.unwrap().as_ref(), b"x");
            if i == 0 {
                std::fs::write(token_file, "rotated-assertion").unwrap();
            } else if i == 1 {
                std::fs::remove_file(token_file).unwrap();
            }
        }
        assert!(download.next().await.is_none());
        assert_eq!(
            *http.assertions.lock().unwrap(),
            ["", "", "first-assertion", "rotated-assertion"]
        );
    }

    #[test]
    fn test_credential_error_message() {
        use azure_core::error::ErrorKind;

        let credential = azure_core::Error::message(ErrorKind::Credential, "private details");
        assert_eq!(
            credential_error_message(&credential).as_deref(),
            Some("failed to obtain Azure access token")
        );
        let other = azure_core::Error::message(ErrorKind::Other, "blob read failed");
        assert_eq!(credential_error_message(&other), None);
    }

    #[test]
    fn test_url_of_backend() {
        let container_name = StringNonEmpty::static_str("container");
        let mut bucket = BucketConf::default(container_name);
        bucket.prefix = Some(StringNonEmpty::static_str("backup 01/prefix/"));
        let config = Config::default(bucket.clone());

        assert_eq!(
            config.url().unwrap().to_string(),
            "azure://container/backup%2001/prefix/"
        );
        bucket.endpoint = Some(StringNonEmpty::static_str("http://endpoint.com"));
        let config = Config::default(bucket);
        assert_eq!(
            config.url().unwrap().to_string(),
            "http://endpoint.com/container/backup%2001/prefix/"
        );
    }

    #[tokio::test]
    async fn test_azblob_config() {
        // Keep this test's environment changes local, including on assertion failure.
        let names = [
            ENV_ACCOUNT_NAME,
            ENV_SHARED_KEY,
            ENV_CLIENT_ID,
            ENV_TENANT_ID,
            ENV_CLIENT_SECRET,
            ENV_FEDERATED_TOKEN_FILE,
            ENV_AUTHORITY_HOST,
            ENV_FEDERATED_TOKEN,
        ];
        let original: Vec<_> = names.iter().map(|name| (name, env::var_os(name))).collect();
        defer! {
            for (name, value) in original {
                match value {
                    Some(value) => env::set_var(name, value),
                    None => env::remove_var(name),
                }
            }
        }
        for name in names {
            env::remove_var(name);
        }
        let container_name = StringNonEmpty::static_str("container");
        let mut bucket = BucketConf::default(container_name);
        bucket.endpoint = Some(StringNonEmpty::static_str("http://127.0.0.1:10000/user"));
        bucket.prefix = Some(StringNonEmpty::static_str("backup 02/prefix"));
        let config = Config::default(bucket.clone());

        assert_eq!(config.account_name.is_none(), true);
        assert_eq!(config.shared_key.is_none(), true);
        assert_eq!(config.credential_info.is_none(), true);
        assert_eq!(config.env_account_name.is_none(), true);
        assert_eq!(config.env_shared_key.is_none(), true);

        env::set_var(ENV_ACCOUNT_NAME, "user1");
        env::set_var(ENV_SHARED_KEY, "cGFzc3dk");
        env::set_var(ENV_CLIENT_ID, "<client_id>");
        env::set_var(ENV_TENANT_ID, "<tenant_id>");
        env::set_var(ENV_CLIENT_SECRET, "<client_secret>");

        let config = Config::default(bucket);

        assert_eq!(
            config.env_account_name.as_ref().unwrap().to_string(),
            "user1"
        );
        assert_eq!(
            config.env_shared_key.as_ref().unwrap().to_string(),
            "cGFzc3dk"
        );

        let cred = config.credential_info.as_ref().unwrap();
        let cred_str = format!(
            "{}, {}, {}",
            cred.client_id.as_str(),
            &cred.tenant_id,
            cred.client_secret.secret()
        );
        assert_eq!(cred_str, "<client_id>, <tenant_id>, <client_secret>");

        let debug_str = format!("{:?}", config);
        assert_eq!(debug_str.contains("<client_secret>"), false);
        assert_eq!(debug_str.contains("cGFzc3dk"), false);

        // A configured workload identity wins over an environment storage key.
        // A missing token file is checked lazily when a token is requested.
        let dir = tempfile::tempdir().unwrap();
        let token_file = dir.path().join("token");
        env::set_var(ENV_FEDERATED_TOKEN_FILE, &token_file);
        env::set_var(ENV_TENANT_ID, "workload-tenant");
        env::set_var(ENV_CLIENT_ID, "workload-client");
        env::set_var(ENV_CLIENT_SECRET, "");
        let mut input = InputConfig::default();
        input.set_bucket("container".to_owned());
        input.set_account_name("explicitaccount".to_owned());
        let config = Config::from_input(input).unwrap();
        assert_eq!(config.get_account_name().unwrap(), "explicitaccount");
        let storage = AzureStorage::new(config.clone()).unwrap();
        let client = storage.client_builder.get_client().await.unwrap();
        assert_eq!(
            client.url().unwrap().as_str(),
            "https://explicitaccount.blob.core.windows.net/container"
        );
        assert!(Arc::ptr_eq(
            &client,
            &storage.client_builder.get_client().await.unwrap()
        ));
        // A custom storage endpoint must not change credential selection.
        let mut custom = config.clone();
        custom.bucket.endpoint = Some(StringNonEmpty::static_str("http://127.0.0.1:10000"));
        let storage = AzureStorage::new(custom).unwrap();
        let client = storage.client_builder.get_client().await.unwrap();
        assert_eq!(
            client.url().unwrap().as_str(),
            "http://127.0.0.1:10000/container"
        );
        check_workload_identity_rotation(&token_file).await;

        // Invalid workload configuration must not fall back to the environment key.
        for (name, value) in [
            (ENV_CLIENT_ID, ""),
            (ENV_TENANT_ID, ""),
            (ENV_TENANT_ID, "invalid tenant"),
            (ENV_AUTHORITY_HOST, "http://login.example.com/"),
            (ENV_FEDERATED_TOKEN, "inline-token"),
        ] {
            let old = env::var_os(name);
            env::set_var(name, value);
            assert!(AzureStorage::new(config.clone()).is_err());
            match old {
                Some(old) => env::set_var(name, old),
                None => env::remove_var(name),
            }
        }

        // Higher priority credentials bypass even an invalid workload identity.
        env::remove_var(ENV_TENANT_ID);
        let mut explicit_config = config.clone();
        explicit_config.shared_key = Some(StringNonEmpty::static_str("cGFzc3dk"));
        assert!(AzureStorage::new(explicit_config.clone()).is_ok());
        explicit_config.account_name = None;
        assert!(AzureStorage::new(explicit_config.clone()).is_ok());
        explicit_config.shared_key = None;
        explicit_config.sas_token = Some(StringNonEmpty::static_str("sig=test"));
        assert!(AzureStorage::new(explicit_config).is_ok());
        let mut secret_config = config;
        secret_config.credential_info = Some(cred.clone());
        assert!(AzureStorage::new(secret_config).is_ok());
    }

    #[ignore = "no available azure cloud service for the test env."]
    #[tokio::test]
    // test in Azurite emulator
    async fn test_azblob_storage() {
        use futures_util::stream;
        let mut input = InputConfig::default();
        input.set_account_name("devstoreaccount1".to_owned());
        input.set_bucket("test".to_owned());
        input.set_shared_key("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==".to_owned());
        input.set_endpoint("http://127.0.0.1:10000/devstoreaccount1".to_owned());
        input.set_prefix("backup 01/prefix/".to_owned());

        let storage = AzureStorage::from_dummy_input(input).unwrap();
        assert_eq!(storage.maybe_prefix_key("t"), "backup 01/prefix/t");
        let mut magic_contents = String::new();
        for _ in 0..4096 {
            // 4 KiB
            magic_contents
                .push_str("qwertyuiopasdfghjklzxcvbnmQWERTYUIOPASDFGHJKLZXCVBNM1234567890\n");
        }
        let size = magic_contents.len() as u64;
        let stream = stream::once(async move { Ok(magic_contents) })
            .boxed()
            .into_async_read();
        storage
            .put("t", PutResource(Box::new(stream)), size)
            .await
            .unwrap();

        let mut reader = storage.get("t");
        let mut buf = Vec::new();
        let get_size = reader.read_to_end(&mut buf).await.unwrap() as u64;
        assert_eq!(get_size, size);
    }

    #[test]
    fn test_config_check() {
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            let config = Config::from_input(input).unwrap();
            AzureStorage::check_config(&config).unwrap();
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            input.set_storage_class("Hot".to_owned());
            let config = Config::from_input(input).unwrap();
            AzureStorage::check_config(&config).unwrap();
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            input.set_storage_class("Hot".to_owned());
            let mut encryption_key = AzureCustomerKey::default();
            encryption_key.set_encryption_key("test".to_owned());
            encryption_key.set_encryption_key_sha256("test".to_owned());
            input.set_encryption_key(encryption_key);
            let config = Config::from_input(input).unwrap();
            assert!(AzureStorage::check_config(&config).is_err());
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            input.set_storage_class("Hot".to_owned());
            input.set_encryption_scope("test".to_owned());
            let config = Config::from_input(input).unwrap();
            assert!(AzureStorage::check_config(&config).is_err());
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            input.set_storage_class("Hot".to_owned());
            let mut encryption_key = AzureCustomerKey::default();
            encryption_key.set_encryption_key("test".to_owned());
            encryption_key.set_encryption_key_sha256("test".to_owned());
            input.set_encryption_key(encryption_key);
            input.set_encryption_scope("test".to_owned());
            let config = Config::from_input(input).unwrap();
            assert!(AzureStorage::check_config(&config).is_err());
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            let mut encryption_key = AzureCustomerKey::default();
            encryption_key.set_encryption_key("test".to_owned());
            encryption_key.set_encryption_key_sha256("test".to_owned());
            input.set_encryption_key(encryption_key);
            let config = Config::from_input(input).unwrap();
            AzureStorage::check_config(&config).unwrap();
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            input.set_encryption_scope("test".to_owned());
            let config = Config::from_input(input).unwrap();
            AzureStorage::check_config(&config).unwrap();
        }
        {
            let mut input = InputConfig::default();
            input.set_bucket("test".to_owned());
            let mut encryption_key = AzureCustomerKey::default();
            input.set_encryption_scope("test".to_owned());
            encryption_key.set_encryption_key("test".to_owned());
            encryption_key.set_encryption_key_sha256("test".to_owned());
            input.set_encryption_key(encryption_key);
            let config = Config::from_input(input).unwrap();
            assert!(AzureStorage::check_config(&config).is_err());
        }
    }
}
