use keyring::Entry;

/// Kite API credentials
#[derive(Debug, Clone)]
pub struct Credentials {
    pub api_key: String,
    pub access_token: String,
}

/// Load credentials from the macOS keyring.
///
/// Expects two entries under `service_name`:
///   - key: "api_key"
///   - key: "access_token"
///
/// Store credentials before running:
///   security add-generic-password -s <service_name> -a api_key      -w <your_api_key>
///   security add-generic-password -s <service_name> -a access_token -w <your_access_token>
pub fn load_credentials(service_name: &str) -> Result<Credentials, keyring::Error> {
    let api_key = Entry::new(service_name, "api_key")?.get_password()?;
    let access_token = Entry::new(service_name, "access_token")?.get_password()?;
    Ok(Credentials { api_key, access_token })
}
