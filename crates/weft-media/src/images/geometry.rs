use super::*;

pub(super) fn validate_view(view: ImageViewport) -> MediaResult<()> {
    if view.width == 0
        || view.height == 0
        || view.width > 4096
        || view.height > 4096
        || !view.zoom.is_finite()
        || !(1.0..=64.0).contains(&view.zoom)
        || !view.center_x.is_finite()
        || !(0.0..=1.0).contains(&view.center_x)
        || !view.center_y.is_finite()
        || !(0.0..=1.0).contains(&view.center_y)
    {
        return Err(MediaError::InvalidInput);
    }
    Ok(())
}

pub(super) fn request(state: &ImageState, pass: ImagePass) -> MediaResult<ImageDecodeRequest> {
    let metadata = state.metadata.as_ref().ok_or(MediaError::InvalidInput)?;
    let view = state.viewport.ok_or(MediaError::InvalidInput)?;
    let width = f64::from(metadata.width);
    let height = f64::from(metadata.height);
    let fit = (f64::from(view.width) / width)
        .min(f64::from(view.height) / height)
        .min(1.0);
    let (region, scale) = match pass {
        ImagePass::Fit => (
            ImageRegion {
                x: 0,
                y: 0,
                width: metadata.width,
                height: metadata.height,
            },
            fit.min(1024.0 / width.max(height)),
        ),
        ImagePass::Detail => {
            let scale = fit * view.zoom;
            let w = (f64::from(view.width) / scale).ceil().min(width) as u32;
            let h = (f64::from(view.height) / scale).ceil().min(height) as u32;
            let x = (view.center_x * width - f64::from(w) / 2.0)
                .max(0.0)
                .min(width - f64::from(w)) as u32;
            let y = (view.center_y * height - f64::from(h) / 2.0)
                .max(0.0)
                .min(height - f64::from(h)) as u32;
            (
                ImageRegion {
                    x,
                    y,
                    width: w,
                    height: h,
                },
                scale,
            )
        }
    };
    Ok(ImageDecodeRequest {
        generation: state.generation,
        source_generation: state.source_generation,
        frame_index: state.frame_index,
        pass,
        region,
        decode_max_edge: (width.max(height) * scale.min(1.0)).ceil().max(1.0) as u32,
        output_width: (f64::from(region.width) * scale)
            .ceil()
            .max(1.0)
            .min(f64::from(view.width)) as u32,
        output_height: (f64::from(region.height) * scale)
            .ceil()
            .max(1.0)
            .min(f64::from(view.height)) as u32,
    })
}

pub(super) fn rgba_bytes(width: u32, height: u32) -> u64 {
    // Include ordinary 64-byte row alignment. Platform outputs must still check
    // their actual allocation against the reservation before retaining them.
    ((u64::from(width) * 4).div_ceil(64) * 64) * u64::from(height)
}
