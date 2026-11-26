// Copyright 2026 Sebastian Dobe <sebastiandobe@mailbox.org>

use crate::from_pg_row::impl_from_pg_row;
use syn::{DeriveInput, ItemMod, ItemTrait, parse_macro_input};

mod cache_backends;
mod cache_trait;
mod from_pg_row;

/// The cache backends of `rauthy_data::cache`, one `mod <name>;` each, see
/// [`cache_backends::expand`].
#[proc_macro_attribute]
pub fn cache_backends(
    _attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    cache_backends::expand(parse_macro_input!(item as ItemMod))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// A backend trait of `rauthy_data::cache`, with `async fn`s, and its forwarding functions on
/// `Cache`, see [`cache_trait::expand`].
#[proc_macro_attribute]
pub fn cache_trait(
    _attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    cache_trait::expand(parse_macro_input!(item as ItemTrait))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

// The idea with this macro impl is that it behaves exactly the same as `hiqlite::macros::FromRow`.
// The important part about it is the `column` attribute.
#[proc_macro_derive(FromPgRow, attributes(column))]
pub fn from_pg_row(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    // TODO could be reworked into returning a result, which would make the impl a bit cleaner
    impl_from_pg_row(parse_macro_input!(input as DeriveInput))
}
