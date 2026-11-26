//! `#[cache_trait]`, see `rauthy_data::cache`.

use proc_macro2::TokenStream;
use quote::quote;
use syn::spanned::Spanned;
use syn::{
    Attribute, FnArg, Ident, ItemTrait, Pat, ReturnType, Signature, TraitItem, TraitItemFn,
    Visibility, parse_quote,
};

/// Turns a backend trait written with `async fn`s into one whose async methods return
/// `impl Future<Output = ..> + Send`, and generates the matching forwarding functions on
/// `Cache`, so a new method is written once and cannot be forgotten in the forwarding.
///
/// - `async fn name(&self, arg: Ty, ..) -> Ret;` becomes `fn name(&self, arg: Ty, ..) -> impl
///   Future<Output = Ret> + Send;`. A plain `async fn` in a trait would not promise `Send`.
/// - `async fn name(..) -> Ret { .. }` keeps its body as the default, in an `async move` block.
///   Arguments it ignores are fine.
/// - `fn name(..) -> Ret;`, for methods that answer from local state without waiting, stays as it
///   is.
///
/// Each method is forwarded by an associated function of the same signature without `&self` on
/// `Cache`, which calls it on the backend selected at startup (`backend()`) via `dispatch!`
/// (`dispatch!(sync ..)` for the plain `fn`s), defaults included, so a backend's override is
/// always called. Its visibility is `pub`, or the one given in `#[forward(..)]`, e.g.
/// `#[forward(pub(crate))]`. Doc comments and other attributes go to both. Methods take `&self`,
/// their other arguments must be plain identifiers, since they are passed on by name.
pub fn expand(mut item: ItemTrait) -> syn::Result<TokenStream> {
    let mut forwards = Vec::with_capacity(item.items.len());
    for trait_item in &mut item.items {
        let TraitItem::Fn(method) = trait_item else {
            return Err(syn::Error::new_spanned(
                trait_item,
                "#[cache_trait] traits only contain methods",
            ));
        };
        forwards.push(method_and_forward(method)?);
    }

    Ok(quote! {
        #item

        impl Cache {
            #(#forwards)*
        }
    })
}

/// Rewrites `method` in place and returns its forwarding method.
fn method_and_forward(method: &mut TraitItemFn) -> syn::Result<TokenStream> {
    let vis = take_forward_vis(&mut method.attrs)?;
    let attrs = method.attrs.clone();
    let args = arg_names(method)?;
    let name = &method.sig.ident;

    if method.sig.asyncness.take().is_none() {
        let sig = without_receiver(&method.sig);
        return Ok(quote! {
            #(#attrs)*
            #vis #sig {
                let backend = backend();
                dispatch!(sync backend, b => b.#name(#(#args),*))
            }
        });
    }

    let ret = match &method.sig.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    };
    method.sig.output = parse_quote!(-> impl ::core::future::Future<Output = #ret> + Send);
    if let Some(body) = &mut method.default {
        *body = parse_quote!({ async move #body });
        method.attrs.push(parse_quote!(#[allow(unused_variables)]));
    }

    let name = &method.sig.ident;
    let sig = without_receiver(&method.sig);
    Ok(quote! {
        #(#attrs)*
        #vis #sig {
            let backend = backend();
            dispatch!(backend, b => b.#name(#(#args),*))
        }
    })
}

/// `sig` without its `&self`, checked by [`arg_names`].
fn without_receiver(sig: &Signature) -> Signature {
    let mut sig = sig.clone();
    sig.inputs = sig.inputs.into_iter().skip(1).collect();
    sig
}

/// Removes `#[forward(vis)]` and returns `vis`, `pub` without it.
fn take_forward_vis(attrs: &mut Vec<Attribute>) -> syn::Result<Visibility> {
    let mut vis = parse_quote!(pub);
    let mut found = false;
    let mut err = None;
    attrs.retain(|attr| {
        if !attr.path().is_ident("forward") {
            return true;
        }
        if found {
            err = Some(syn::Error::new_spanned(attr, "duplicate #[forward(..)]"));
        }
        found = true;
        match attr.parse_args::<Visibility>() {
            Ok(v) => vis = v,
            Err(e) => err = Some(e),
        }
        false
    });
    err.map_or(Ok(vis), Err)
}

/// The names of the arguments after `&self`.
fn arg_names(method: &TraitItemFn) -> syn::Result<Vec<Ident>> {
    let mut inputs = method.sig.inputs.iter();
    match inputs.next() {
        Some(FnArg::Receiver(r)) if r.reference.is_some() && r.mutability.is_none() => {}
        _ => {
            return Err(syn::Error::new(
                method.sig.span(),
                "#[cache_trait] methods take `&self`",
            ));
        }
    }
    inputs
        .map(|arg| match arg {
            FnArg::Typed(t) => match &*t.pat {
                Pat::Ident(p) if p.by_ref.is_none() && p.subpat.is_none() => Ok(p.ident.clone()),
                pat => Err(syn::Error::new_spanned(
                    pat,
                    "#[cache_trait] arguments must be plain identifiers, they are passed on by name",
                )),
            },
            FnArg::Receiver(r) => Err(syn::Error::new_spanned(r, "unexpected receiver")),
        })
        .collect()
}
