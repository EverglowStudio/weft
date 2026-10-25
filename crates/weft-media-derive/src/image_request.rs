use crate::{
    CasSource, DerivationRequest, Error, MAX_INPUT_PIXELS, Operation, Result, ToolIdentity,
};
use weft_media::{SourceIdentity, images::ImageDerivativeRequest};

/// Convert `weft_media::images`'s current whole-image demand into the existing `weft-media-derive` PNG recipe.
///
/// The host supplies a real, fixed CAS manifest and inspected image tools. Its
/// immutable CAS version must equal the content hash; versioned files or archive
/// entries must first use the existing CAS import path. This pure conversion
/// does not verify CAS bytes or execute tools; the `weft-media-derive` worker still does both.
///
/// `weft_media::images` emits either no region or the complete stored header rectangle, before
/// orientation is known. Those bounds never select a crop, even for the reason
/// `TileReaderRequired`. The worker probes the actual dimensions and applies
/// orientation through `Thumbnail`. Explicit oriented ROI is a separate API.
pub fn image_request(
    source: CasSource,
    demand: ImageDerivativeRequest,
    tools: ToolIdentity,
) -> Result<DerivationRequest> {
    if source.version != source.hash {
        return Err(Error::Invalid("CAS image version must equal its hash"));
    }
    if !matches!(&demand.original, SourceIdentity::Cas { hash } if hash == &source.hash) {
        return Err(Error::Invalid("image demand does not match the CAS source"));
    }
    if demand.frame_index != 0 || demand.recipe_version != 1 || demand.max_edge != 1024 {
        return Err(Error::Invalid(
            "unsupported M08 image recipe, frame or edge",
        ));
    }
    if let Some(region) = demand.region {
        if region.x != 0 || region.y != 0 || region.width == 0 || region.height == 0 {
            return Err(Error::Invalid(
                "M08 image bounds must cover the stored image",
            ));
        }
        if u64::from(region.width) * u64::from(region.height) > MAX_INPUT_PIXELS {
            return Err(Error::Capacity);
        }
    }
    let request = DerivationRequest {
        recipe_version: demand.recipe_version,
        source,
        operation: Operation::Thumbnail { max_edge: 1024 },
        tools,
    };
    // Retain `weft-media-derive`'s source, recipe, tool-family/fingerprint and serialized budget
    // checks before a caller can submit the request to the existing runner.
    request.canonical()?;
    Ok(request)
}
