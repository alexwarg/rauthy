//! `#[cache_backends]`, see `rauthy_data::cache`.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Item, ItemMod};

/// Gates each `mod <name>;` of the module with the feature `cache_be_<name>`, and generates next
/// to it, for the backends built: `CacheClient`, its `From<<module>::<name>::Backend>`,
/// `dispatch!`, `registry()`, and a build error without any backend.
///
/// `dispatch!(|b| b.method(args))` calls a method on the backend selected at startup (`backend()`).
/// One backend built: its variant holds the backend itself, and `dispatch!` returns the backend's
/// future as it is. Several: the variants are boxed, and `dispatch!` matches and awaits in an
/// `async` block. `dispatch!(sync, |b| ..)` matches without one, for the sync methods. Which case
/// applies is a cfg predicate: exactly one of the features.
pub fn expand(mut module: ItemMod) -> syn::Result<TokenStream> {
    let Some((_, items)) = &mut module.content else {
        return Err(syn::Error::new_spanned(
            &module,
            "#[cache_backends] needs a module with a body: `mod be { mod <name>; .. }`",
        ));
    };

    let mut names = Vec::new();
    for item in items.iter_mut() {
        if let Item::Mod(m) = item
            && m.content.is_none()
        {
            let feature = format!("cache_be_{}", m.ident);
            m.attrs.push(syn::parse_quote!(#[cfg(feature = #feature)]));
            names.push(m.ident.clone());
        }
    }
    let module_ident = &module.ident;
    let features = names
        .iter()
        .map(|n| format!("cache_be_{n}"))
        .collect::<Vec<_>>();
    let labels = names.iter().map(ToString::to_string).collect::<Vec<_>>();
    let variants = labels
        .iter()
        .map(|n| format_ident!("{}", camel_case(n)))
        .collect::<Vec<_>>();

    // exactly one backend built
    let only = features.iter().enumerate().map(|(i, f)| {
        let others = features
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(_, o)| o);
        quote!(all(feature = #f, not(any(#(feature = #others),*))))
    });
    let single = quote!(any(#(#only),*));

    let missing = format!(
        "Rauthy needs a cache backend, enable at least one of the features: {}",
        features
            .iter()
            .map(|f| format!("`{f}`"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    Ok(quote! {
        #module

        #[cfg(not(any(#(feature = #features),*)))]
        compile_error!(#missing);

        /// The cache backend selected at startup, called through `Cache`.
        pub enum CacheClient {
            #(
                #[cfg(all(feature = #features, #single))]
                #variants(#module_ident::#names::Backend),
                #[cfg(all(feature = #features, not(#single)))]
                #variants(Box<#module_ident::#names::Backend>),
            )*
        }

        #(
            #[cfg(all(feature = #features, #single))]
            impl From<#module_ident::#names::Backend> for CacheClient {
                fn from(backend: #module_ident::#names::Backend) -> Self {
                    Self::#variants(backend)
                }
            }
            #[cfg(all(feature = #features, not(#single)))]
            impl From<#module_ident::#names::Backend> for CacheClient {
                fn from(backend: #module_ident::#names::Backend) -> Self {
                    Self::#variants(Box::new(backend))
                }
            }
        )*

        /// `dispatch!(|b| b.method(args))` calls `method` on the backend selected at startup
        /// (`backend()`), with `b` bound to it, and returns its future: the future `Cache`
        /// returns. `dispatch!(sync, |b| ..)` for the methods without a future.
        #[cfg(#single)]
        macro_rules! dispatch {
            (sync, |$b:ident| $call:expr) => {
                dispatch!(|$b| $call)
            };
            (|$b:ident| $call:expr) => {
                match backend() {
                    #(#[cfg(feature = #features)] CacheClient::#variants($b) => $call,)*
                }
            };
        }
        /// `dispatch!(|b| b.method(args))` calls `method` on the backend selected at startup
        /// (`backend()`), with `b` bound to it, and returns its future: the future `Cache`
        /// returns. `dispatch!(sync, |b| ..)` for the methods without a future.
        ///
        /// The backend is looked up on the call, not on the first poll, like with one backend.
        #[cfg(not(#single))]
        macro_rules! dispatch {
            (sync, |$b:ident| $call:expr) => {
                match backend() {
                    #(#[cfg(feature = #features)] CacheClient::#variants($b) => $call,)*
                }
            };
            (|$b:ident| $call:expr) => {{
                let backend = backend();
                async move {
                    match backend {
                        #(#[cfg(feature = #features)] CacheClient::#variants($b) => $call.await,)*
                    }
                }
            }};
        }

        /// All backends, also those missing from this build (without `parse`).
        pub(crate) fn registry() -> Vec<config::Registered> {
            vec![
                #(
                    config::Registered {
                        name: #labels,
                        parse: {
                            #[cfg(feature = #features)]
                            let parse = Some(#module_ident::#names::parse_config as config::ParseFn);
                            #[cfg(not(feature = #features))]
                            let parse = None;
                            parse
                        },
                    },
                )*
            ]
        }
    })
}

/// `vkv` -> `Vkv`, `my_cache` -> `MyCache`
fn camel_case(name: &str) -> String {
    name.split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map_or_else(String::new, |c| c.to_uppercase().chain(chars).collect())
        })
        .collect()
}
