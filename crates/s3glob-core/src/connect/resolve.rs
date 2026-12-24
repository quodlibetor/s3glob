//! What the SDK's own resolver of endpoints says, which no request asks.

use aws_sdk_s3::config::endpoint::{DefaultResolver, Params, ParamsBuilder, ResolveEndpoint as _};
use futures_util::FutureExt as _;

/// A name that every store could have.
pub(super) const PLAIN_BUCKET: &str = "bucket";

/// What the settings ask of every endpoint of AWS's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Flags {
    pub(super) fips: bool,
    pub(super) dual_stack: bool,
}

impl Flags {
    #[cfg(test)]
    pub(super) const NONE: Self = Flags {
        fips: false,
        dual_stack: false,
    };

    /// A question for [`url`].
    pub(super) fn asking(self) -> ParamsBuilder {
        let Flags { fips, dual_stack } = self;
        Params::builder().use_fips(fips).use_dual_stack(dual_stack)
    }
}

/// The address that the SDK would send a request to, or why it has none.
pub(super) fn url(params: ParamsBuilder) -> Result<String, String> {
    let params = params.build().map_err(|err| err.to_string())?;
    match DefaultResolver::new()
        .resolve_endpoint(&params)
        .now_or_never()
    {
        Some(Ok(found)) => Ok(found.url().to_owned()),
        Some(Err(err)) => Err(err.to_string()),
        None => Err("the SDK's resolver waits".to_owned()),
    }
}
