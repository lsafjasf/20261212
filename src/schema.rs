use crate::error::Diagnostic;
use std::collections::{BTreeMap, BTreeSet};

pub const DEMO_SCHEMA_HEX: &str = "0200020400457870720700010003004e696c00020003004c69740303000300416464080000040005004c6162656c06050005004f776e657208010006000400426c6f620707000400466c616702010200496404";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VariantDecl {
    pub tag: u16,
    pub name: String,
    pub payload: Option<String>,
}

impl VariantDecl {
    pub fn new(tag: u16, name: &str, payload: Option<&str>) -> Self {
        Self {
            tag,
            name: name.to_string(),
            payload: payload.map(str::to_string),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnionDecl {
    pub id: u16,
    pub variants: BTreeMap<u16, VariantDecl>,
}

impl UnionDecl {
    pub fn new(id: u16) -> Self {
        Self {
            id,
            variants: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, variant: VariantDecl) {
        self.variants.insert(variant.tag, variant);
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClosureSchema {
    pub name: String,
    pub root: String,
    pub primitives: BTreeSet<String>,
    pub aliases: BTreeMap<String, String>,
    pub unions: BTreeMap<String, UnionDecl>,
}

#[derive(Clone, Debug, Default)]
pub struct SchemaValidation {
    pub ok: bool,
    pub errors: Vec<Diagnostic>,
}

impl ClosureSchema {
    pub fn demo_expr() -> Self {
        let mut primitives = BTreeSet::new();
        for name in ["Unit", "I64", "U64", "String", "Bytes", "Bool"] {
            primitives.insert(name.to_string());
        }

        let mut aliases = BTreeMap::new();
        aliases.insert("Id".to_string(), "String".to_string());

        let mut expr = UnionDecl::new(0);
        expr.insert(VariantDecl::new(1, "Nil", None));
        expr.insert(VariantDecl::new(2, "Lit", Some("I64")));
        expr.insert(VariantDecl::new(3, "Add", Some("Expr")));
        expr.insert(VariantDecl::new(4, "Label", Some("Id")));
        expr.insert(VariantDecl::new(5, "Owner", Some("U64")));
        expr.insert(VariantDecl::new(6, "Blob", Some("Bytes")));
        expr.insert(VariantDecl::new(7, "Flag", Some("Bool")));

        let mut unions = BTreeMap::new();
        unions.insert("Expr".to_string(), expr);

        Self {
            name: "TUC1 Expr closure".to_string(),
            root: "Expr".to_string(),
            primitives,
            aliases,
            unions,
        }
    }

    pub fn variant(&self, union_name: &str, tag: u16) -> Option<&VariantDecl> {
        self.unions.get(union_name)?.variants.get(&tag)
    }

    pub fn is_terminal_type(&self, name: &str) -> bool {
        self.primitives.contains(name) || self.unions.contains_key(name)
    }

    pub fn resolve_alias(&self, name: &str) -> Result<String, Diagnostic> {
        let mut current = name.to_string();
        let mut chain = vec![current.clone()];

        while let Some(target) = self.aliases.get(&current) {
            if let Some(cycle_start) = chain.iter().position(|value| value == target) {
                let mut cycle = chain[cycle_start..].to_vec();
                cycle.push(target.clone());
                return Err(Diagnostic::schema(
                    "recursive_alias",
                    0,
                    format!("$.aliases.{name}"),
                    format!("recursive alias chain: {}", cycle.join(" -> ")),
                ));
            }
            chain.push(target.clone());
            current = target.clone();
        }

        Ok(current)
    }

    pub fn validate_closure(&self) -> SchemaValidation {
        let mut errors = Vec::new();

        if !self.unions.contains_key(&self.root) {
            errors.push(Diagnostic::schema(
                "unknown_type",
                0,
                "$.root",
                format!("root union {} is not declared", self.root),
            ));
        }

        for (alias, target) in &self.aliases {
            match self.resolve_alias(alias) {
                Ok(resolved) => {
                    if !self.is_terminal_type(&resolved) {
                        errors.push(Diagnostic::schema(
                            "unknown_type",
                            0,
                            format!("$.aliases.{alias}"),
                            format!("alias {alias} resolves to undeclared type {target}"),
                        ));
                    }
                }
                Err(diagnostic) => errors.push(diagnostic),
            }
        }

        for (union_name, union) in &self.unions {
            for variant in union.variants.values() {
                let Some(payload) = &variant.payload else {
                    continue;
                };

                if self.primitives.contains(payload) || self.unions.contains_key(payload) {
                    continue;
                }

                match self.resolve_alias(payload) {
                    Ok(resolved) => {
                        if !self.is_terminal_type(&resolved) {
                            errors.push(Diagnostic::schema(
                                "unknown_type",
                                0,
                                format!("$.unions.{union_name}.variants.{}.payload", variant.tag),
                                format!(
                                    "variant {} payload type {payload} is not closed",
                                    variant.name
                                ),
                            ));
                        }
                    }
                    Err(diagnostic) => errors.push(diagnostic),
                }
            }
        }

        SchemaValidation {
            ok: errors.is_empty(),
            errors,
        }
    }
}

pub fn decode_demo_schema_hex() -> Vec<u8> {
    let hex = DEMO_SCHEMA_HEX;
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for index in (0..hex.len()).step_by(2) {
        let value = u8::from_str_radix(&hex[index..index + 2], 16).expect("valid schema hex");
        bytes.push(value);
    }
    bytes
}
