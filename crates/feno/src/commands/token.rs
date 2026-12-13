use crate::{
    cli::write_output,
    client::{ControlClient, encode_uri_component},
};
use anyhow::{Context, Result};
use clap::{Subcommand, ValueEnum};
use feno_protocol::{
    parse_duration_str,
    ui_api::{
        CallerRole, CreateTokenRequest, CreatedToken, ListTokensResponse, RevokeTokenResponse,
    },
};
use http::Method;
use std::{io::Write, time::SystemTime};

#[derive(Debug, Clone, Subcommand)]
pub enum TokenCommands {
    /// Create a scoped token and print the credential once.
    Create {
        name: String,
        #[arg(long, value_enum, default_value = "viewer")]
        role: TokenRole,
        /// Optional validity period, such as 30m or 24h.
        #[arg(long)]
        expires_in: Option<String>,
    },
    /// List token metadata.
    #[command(alias = "list")]
    Ls,
    /// Revoke a token and all browser sessions issued from it.
    Revoke { id: String },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TokenRole {
    Viewer,
    Operator,
    Approver,
    Admin,
}

impl From<TokenRole> for CallerRole {
    fn from(role: TokenRole) -> Self {
        match role {
            TokenRole::Viewer => Self::Viewer,
            TokenRole::Operator => Self::Operator,
            TokenRole::Approver => Self::Approver,
            TokenRole::Admin => Self::Admin,
        }
    }
}

pub async fn run<W: Write + Send + ?Sized>(
    client: &ControlClient,
    command: &TokenCommands,
    json: bool,
    out: &mut W,
) -> Result<()> {
    match command {
        TokenCommands::Create {
            name,
            role,
            expires_in,
        } => {
            let expires_at = expires_in
                .as_deref()
                .map(|period| -> Result<i64> {
                    let expiry = SystemTime::now()
                        .checked_add(parse_duration_str(period)?)
                        .context("token expiration is too far in the future")?;
                    Ok(i64::try_from(
                        expiry.duration_since(SystemTime::UNIX_EPOCH)?.as_millis(),
                    )?)
                })
                .transpose()?;
            let request = CreateTokenRequest {
                name: name.clone(),
                role: (*role).into(),
                expires_at,
            };
            let response: CreatedToken = client
                .request_json(Method::POST, "/v1/auth/tokens", Some(&request))
                .await?;
            write_output(out, json, &response, |created| created.token.clone())?;
        }
        TokenCommands::Ls => {
            let response: ListTokensResponse = client
                .request_json::<(), _>(Method::GET, "/v1/auth/tokens", None)
                .await?;
            write_output(out, json, &response, |list| {
                let mut lines = vec!["ID\tROLE\tSTATUS\tNAME".to_string()];
                let now = SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .map_or(0, |duration| duration.as_millis() as i64);
                lines.extend(list.tokens.iter().map(|token| {
                    let status = if token.revoked_at.is_some() {
                        "revoked"
                    } else if token.expires_at.is_some_and(|expiry| expiry <= now) {
                        "expired"
                    } else {
                        "active"
                    };
                    format!(
                        "{}\t{}\t{}\t{}",
                        token.id,
                        role_label(token.role),
                        status,
                        token.name
                    )
                }));
                lines.join("\n")
            })?;
        }
        TokenCommands::Revoke { id } => {
            let path = format!("/v1/auth/tokens/{}", encode_uri_component(id));
            let response: RevokeTokenResponse = client
                .request_json::<(), _>(Method::DELETE, &path, None)
                .await?;
            write_output(out, json, &response, |result| {
                format!("Revoked {}", result.id)
            })?;
        }
    }
    Ok(())
}

fn role_label(role: CallerRole) -> &'static str {
    match role {
        CallerRole::Viewer => "viewer",
        CallerRole::Operator => "operator",
        CallerRole::Approver => "approver",
        CallerRole::Admin => "admin",
    }
}
