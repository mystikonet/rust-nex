#![cfg(feature = "datastore")]

use rnex_server::{ConnectionInitData, EnvVarError, RnexManager, RnexModule, env_var};
use sqlx::PgPool;
use thiserror::Error;

use crate::{datastore::DatastoreUser, s3presigner::S3Presigner};

pub mod datastore;
pub(crate) mod s3presigner;

#[derive(Debug)]
pub struct DatastoreManager {
    db_pool: PgPool,
    s3_presigner: S3Presigner,
    #[cfg(feature = "splatoon2")]
    posts: std::sync::Mutex<Vec<datastore::StoredCoconutPost>>,
}
pub struct DatastoreModule;
impl RnexManager for DatastoreManager {
    type User = DatastoreUser;
    type InitData = ConnectionInitData;
    async fn init_new_user(
        this: rnex_server::PassthroughInitModule<Self>,
        mod_holder: &rnex_server::ModuleHolder,
        _: &rnex_rmc::RmcConnection,
        _: &Self::InitData,
        _: rnex_server::WeakPassthroughInitModule<Self::User>,
    ) -> Self::User {
        DatastoreUser {
            dm: this,
            base: mod_holder
                .get_ref_init_pt()
                .expect("datastore module cannot work without base module"),
        }
    }
}

#[derive(Error, Debug)]
pub enum ModuleInitError {
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[cfg(feature = "splatoon2")]
    #[error(transparent)]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error(transparent)]
    Env(#[from] EnvVarError),
}

impl RnexModule for DatastoreModule {
    type Manager = DatastoreManager;
    type InitError = ModuleInitError;

    async fn create_manager(
        _mod_holder: &rnex_server::ModuleHolder,
    ) -> Result<Self::Manager, Self::InitError> {
        let db_pool = PgPool::connect(&env_var("RNEX_DATASTORE_DATABASE")?).await?;
        #[cfg(feature = "splatoon2")]
        sqlx::migrate!("./migrations").run(&db_pool).await?;
        Ok(DatastoreManager {
            db_pool,
            s3_presigner: S3Presigner::new(
                env_var("RNEX_DATASTORE_S3_ENDPOINT")?
                    .trim_end_matches('/')
                    .to_string(),
                env_var("RNEX_DATASTORE_S3_BUCKET")?,
            ),
            #[cfg(feature = "splatoon2")]
            posts: Default::default(),
        })
    }
}
