//! Hiqlite types for the SQL code.
//!
//! All SQL code imports `params!`, `sql!`, `sql_map!`, `Params`, `Row`, `FromRow` and `SqlShape`
//! from here instead of `hiqlite`,
//! and `DB::hql()` returns [`Client`]. With the `hiqlite` feature, these are plain re-exports of
//! the hiqlite types. Without it, they are stubs with the same names and signatures, so the
//! `if is_hiqlite() { .. } else { .. }` branches still compile. [`crate::is_hiqlite`] is then
//! always `false`, so these branches are dead code and removed by the compiler, and the stubs are
//! never called.

#[cfg(feature = "hiqlite")]
pub use hiqlite::{
    Client, Params, ReadPolicy, Row,
    macros::{FromRow, SqlShape, sql, sql_map},
    params,
};
#[cfg(not(feature = "hiqlite"))]
pub use stub::*;

#[cfg(not(feature = "hiqlite"))]
mod stub {
    pub use crate::{params, sql, sql_map};
    /// Accepts the same `#[column(..)]` attributes as hiqlite's derive, but generates nothing.
    pub use rauthy_derive::NoopFromRow as FromRow;
    /// Only hiqlite's compile-time query check uses the shape: nothing to generate.
    pub use rauthy_derive::NoopSqlShape as SqlShape;
    use rauthy_error::ErrorResponse;
    use std::borrow::Cow;
    use std::marker::PhantomData;

    /// Same variants as `hiqlite::ReadPolicy`.
    #[derive(Debug, Clone, Copy)]
    pub enum ReadPolicy {
        LeaseRead,
        ReadIndex,
    }

    pub struct BackupListing {
        pub name: String,
        pub last_modified: i64,
        pub size: Option<u64>,
    }

    /// Uninhabited, like everything returned by the stubs: it can never exist.
    #[derive(Debug)]
    pub enum Error {}

    impl std::fmt::Display for Error {
        fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match *self {}
        }
    }

    impl std::error::Error for Error {}

    impl From<Error> for ErrorResponse {
        fn from(value: Error) -> Self {
            match value {}
        }
    }

    /// Uninhabited: a stub `Param` never exists.
    pub enum Param {}

    pub type Params = Vec<Param>;

    pub struct Row<'a>(PhantomData<&'a ()>);

    impl Row<'_> {
        pub fn get<T>(&mut self, _idx: &str) -> T {
            unreachable!("Hiqlite is not compiled in")
        }

        pub fn try_get<T>(&mut self, _idx: &str) -> Result<T, Error> {
            unreachable!("Hiqlite is not compiled in")
        }
    }

    /// Never constructed: `DB::hql()` panics without the `hiqlite` feature.
    ///
    /// The generic parameter lists match hiqlite 1:1, because some call sites use turbofish
    /// (e.g. `query_as::<Jwk, _>`). The trait bounds on `T` are left out on purpose: the build
    /// with the `hiqlite` feature checks them.
    pub struct Client;

    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "the same `async` signatures as hiqlite's `Client`, for the shared call sites"
    )]
    impl Client {
        pub async fn execute<S>(&self, _sql: S, _params: Params) -> Result<usize, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn execute_returning<S>(
            &self,
            _sql: S,
            _params: Params,
        ) -> Result<Vec<Result<Row<'_>, Error>>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn execute_returning_one<S>(
            &self,
            _sql: S,
            _params: Params,
        ) -> Result<Row<'_>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn execute_returning_map_one<S, T>(
            &self,
            _sql: S,
            _params: Params,
        ) -> Result<T, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_as<T, S>(&self, _stmt: S, _params: Params) -> Result<Vec<T>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_as_one<T, S>(&self, _stmt: S, _params: Params) -> Result<T, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_as_optional<T, S>(
            &self,
            _stmt: S,
            _params: Params,
        ) -> Result<Option<T>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_map<T, S>(&self, _stmt: S, _params: Params) -> Result<Vec<T>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_map_one<T, S>(&self, _stmt: S, _params: Params) -> Result<T, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_map_optional<T, S>(
            &self,
            _stmt: S,
            _params: Params,
        ) -> Result<Option<T>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_consistent<S>(
            &self,
            _stmt: S,
            _params: Params,
            _read_policy: ReadPolicy,
        ) -> Result<Vec<Row<'_>>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_raw<S>(&self, _stmt: S, _params: Params) -> Result<Vec<Row<'_>>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn query_raw_one<S>(&self, _stmt: S, _params: Params) -> Result<Row<'_>, Error>
        where
            S: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn txn<C, Q>(&self, _sql: Q) -> Result<Vec<Result<usize, Error>>, Error>
        where
            Q: IntoIterator<Item = (C, Params)>,
            C: Into<Cow<'static, str>>,
        {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn is_healthy_db(&self) -> Result<(), Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn shutdown(&self) -> Result<(), Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn backup(&self) -> Result<(), Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn backup_list_local(&self) -> Result<Vec<BackupListing>, Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn backup_list_s3(&self) -> Result<Vec<BackupListing>, Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        pub async fn backup_file_local(&self, _filename: &str) -> Result<tokio::fs::File, Error> {
            unreachable!("Hiqlite is not compiled in")
        }

        #[must_use = "the stub fails when used"]
        pub fn backup_s3_stream(
            &self,
            _object: String,
        ) -> Result<cryptr::stream::writer::channel_writer::ChannelReceiver, Error> {
            unreachable!("Hiqlite is not compiled in")
        }
    }
}

/// Stand-in for `hiqlite::params!` in builds without the `hiqlite` feature. Takes every argument
/// by value like hiqlite does (`Param::from(arg)`), so the dead hiqlite branches type-check and
/// lint the same in both builds, and returns empty [`Params`].
#[cfg(not(feature = "hiqlite"))]
#[macro_export]
macro_rules! params {
    ( $( $p:expr ),* $(,)? ) => {{
        $( let _param = $p; )*
        $crate::hql::Params::new()
    }};
}

/// Stand-in for `hiqlite::macros::sql!`, which checks a query at compile time and emits it
/// unchanged: here it only emits it.
#[cfg(not(feature = "hiqlite"))]
#[macro_export]
macro_rules! sql {
    ($sql:expr $(,)?) => {
        $sql
    };
}

/// Stand-in for `hiqlite::macros::sql_map!`, which also checks the columns against the type: here
/// it only emits the query.
#[cfg(not(feature = "hiqlite"))]
#[macro_export]
macro_rules! sql_map {
    ($ty:ty, $sql:expr $(,)?) => {
        $sql
    };
}

#[cfg(all(test, not(feature = "hiqlite")))]
mod tests {
    use super::{Client, FromRow, Params, Row};

    #[allow(dead_code)]
    #[derive(FromRow)]
    struct Entity {
        #[column(from_i64)]
        count: u32,
    }

    #[allow(dead_code)]
    struct Manual(String);

    impl From<&mut Row<'_>> for Manual {
        fn from(row: &mut Row<'_>) -> Self {
            Self(row.get("name"))
        }
    }

    /// Mirrors the shapes of the call sites. It only needs to compile, the stubs are never called.
    #[allow(dead_code, unreachable_code)]
    async fn call_sites_compile(client: &Client) -> Result<(), rauthy_error::ErrorResponse> {
        let name = "x".to_string();
        let id = 1i64;
        let _: Vec<String> = client
            .query_as::<String, _>("SELECT 1", params!(name.clone(), &id))
            .await?;
        let _: Manual = client.query_map_one("SELECT 1", params!(&name)).await?;
        let _: i64 = client
            .query_raw("SELECT 1", params!())
            .await?
            .remove(0)
            .get("c");

        let mut txn: Vec<(&str, Params)> = Vec::new();
        txn.push(("DELETE", params!(name.clone(), id)));
        for res in client.txn(txn).await? {
            res?;
        }
        // arguments are only borrowed, so they stay usable
        let _ = (name, id);
        Ok(())
    }

    #[test]
    fn params_is_empty() {
        let name = "x".to_string();
        assert!(params!(name, 1, "y").is_empty());
    }
}
