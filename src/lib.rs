//! TUC1 tagged-union container and type-closure validator.

pub mod accuracy;
pub mod bench;
pub mod codec;
pub mod crc;
pub mod error;
pub mod generate;
pub mod schema;
pub mod validator;
pub mod value;

pub use error::{Diagnostic, VerifyReport};
pub use schema::{ClosureSchema, SchemaValidation};
