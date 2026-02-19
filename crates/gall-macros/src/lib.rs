use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, Data, DeriveInput, Fields, Type};

#[proc_macro_derive(Nutment)]
pub fn derive_nutment(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = input.ident;

    let (field_ident, field_ty) = match input.data {
        Data::Struct(ref s) => match s.fields {
            Fields::Named(ref fields) => {
                let mut found = None;
                for f in &fields.named {
                    let Some(ident) = &f.ident else {
                        continue;
                    };
                    let n = ident.to_string();
                    if n == "id" || n == "key" {
                        found = Some((ident.clone(), f.ty.clone()));
                        break;
                    }
                }
                match found {
                    Some(x) => x,
                    None => {
                        return syn::Error::new_spanned(
                            name,
                            "Nutment derive requires a named field `id` or `key`",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            }
            _ => {
                return syn::Error::new_spanned(
                    name,
                    "Nutment derive only supports structs with named fields",
                )
                .to_compile_error()
                .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(name, "Nutment derive only supports structs")
                .to_compile_error()
                .into();
        }
    };

    let body = match field_ty {
        Type::Path(tp) => {
            let last = tp
                .path
                .segments
                .last()
                .map(|s| s.ident.to_string())
                .unwrap_or_default();
            if last == "String" {
                quote! { self.#field_ident.as_str() }
            } else {
                return syn::Error::new_spanned(
                    field_ident,
                    "Nutment derive supports `String` or `&str` fields only (implement Nutment manually for other ID types)",
                ).to_compile_error().into();
            }
        }
        Type::Reference(tr) => {
            if let Type::Path(tp) = *tr.elem {
                let last = tp
                    .path
                    .segments
                    .last()
                    .map(|s| s.ident.to_string())
                    .unwrap_or_default();
                if last == "str" {
                    quote! { self.#field_ident }
                } else {
                    return syn::Error::new_spanned(
                        field_ident,
                        "Nutment derive supports `&str` references only (implement Nutment manually for other ID types)",
                    ).to_compile_error().into();
                }
            } else {
                return syn::Error::new_spanned(
                    field_ident,
                    "Nutment derive supports `&str` references only (implement Nutment manually for other ID types)",
                ).to_compile_error().into();
            }
        }
        _ => {
            return syn::Error::new_spanned(
                field_ident,
                "Nutment derive supports `String` or `&str` fields only (implement Nutment manually for other ID types)",
            ).to_compile_error().into();
        }
    };

    let expanded = quote! {
        impl gall::model::Nutment for #name {
            fn id(&self) -> &str {
                #body
            }
        }
    };

    expanded.into()
}
