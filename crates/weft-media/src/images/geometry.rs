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

/// Plan one Detail region without constructing an ImageState or admitting a
/// decoder. The caller supplies already verified, EXIF-oriented dimensions.
pub fn detail_geometry(
    oriented_width: u32,
    oriented_height: u32,
    view: ImageViewport,
) -> MediaResult<ImageDetailGeometry> {
    validate_view(view)?;
    if oriented_width == 0 || oriented_height == 0 {
        return Err(MediaError::InvalidInput);
    }
    let width = f64::from(oriented_width);
    let height = f64::from(oriented_height);
    let fit = (f64::from(view.width) / width)
        .min(f64::from(view.height) / height)
        .min(1.0);
    let scale = fit * view.zoom;
    let w = (f64::from(view.width) / scale).ceil().min(width) as u32;
    let h = (f64::from(view.height) / scale).ceil().min(height) as u32;
    let x = (view.center_x * width - f64::from(w) / 2.0)
        .max(0.0)
        .min(width - f64::from(w)) as u32;
    let y = (view.center_y * height - f64::from(h) / 2.0)
        .max(0.0)
        .min(height - f64::from(h)) as u32;
    Ok(ImageDetailGeometry {
        region: ImageRegion {
            x,
            y,
            width: w,
            height: h,
        },
        source_scale: scale,
        source_origin_x: ((f64::from(view.width) - f64::from(w) * scale) / 2.0).max(0.0)
            - f64::from(x) * scale,
        source_origin_y: ((f64::from(view.height) - f64::from(h) * scale) / 2.0).max(0.0)
            - f64::from(y) * scale,
    })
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
            let detail = detail_geometry(metadata.width, metadata.height, view)?;
            (detail.region, detail.source_scale)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn viewport() -> ImageViewport {
        ImageViewport {
            width: 1000,
            height: 1000,
            zoom: 4.0,
            center_x: 0.5,
            center_y: 0.5,
        }
    }

    fn near(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
    }

    #[test]
    fn oriented_original_roi_and_tile_placement_match_the_contract_example() {
        let detail = detail_geometry(4000, 6000, viewport()).unwrap();
        assert_eq!(
            detail.region,
            ImageRegion {
                x: 1250,
                y: 2250,
                width: 1500,
                height: 1500
            }
        );
        near(detail.source_scale, 2.0 / 3.0);
        near(detail.source_origin_x + 1250.0 * detail.source_scale, 0.0);
        near(detail.source_origin_y + 2250.0 * detail.source_scale, 0.0);
        near(1500.0 * detail.source_scale, 1000.0);
    }

    #[test]
    fn small_sources_stay_unenlarged_and_center_in_unused_viewport_space() {
        let detail = detail_geometry(
            300,
            200,
            ImageViewport {
                zoom: 1.0,
                ..viewport()
            },
        )
        .unwrap();
        assert_eq!(
            detail.region,
            ImageRegion {
                x: 0,
                y: 0,
                width: 300,
                height: 200
            }
        );
        near(detail.source_scale, 1.0);
        near(detail.source_origin_x, 350.0);
        near(detail.source_origin_y, 400.0);
    }

    #[test]
    fn boundary_centers_keep_regions_half_open_and_origins_aligned_to_integer_crops() {
        for center in [0.0, 0.333, 1.0] {
            let detail = detail_geometry(
                601,
                401,
                ImageViewport {
                    width: 101,
                    height: 99,
                    zoom: 3.7,
                    center_x: center,
                    center_y: center,
                },
            )
            .unwrap();
            let region = detail.region;
            assert!(region.width > 0 && region.height > 0);
            assert!(region.x.checked_add(region.width).unwrap() <= 601);
            assert!(region.y.checked_add(region.height).unwrap() <= 401);
            // Ceil makes both cropped axes fill/overshoot this viewport. Their
            // placement starts at zero, with the fractional overflow clipped.
            near(
                detail.source_origin_x + f64::from(region.x) * detail.source_scale,
                0.0,
            );
            near(
                detail.source_origin_y + f64::from(region.y) * detail.source_scale,
                0.0,
            );
            assert!(f64::from(region.width) * detail.source_scale >= 101.0);
            assert!(f64::from(region.height) * detail.source_scale >= 99.0);
            if center == 0.0 {
                assert_eq!((region.x, region.y), (0, 0));
            }
            if center == 1.0 {
                assert_eq!(
                    (region.x + region.width, region.y + region.height),
                    (601, 401)
                );
            }
        }
    }

    #[test]
    fn pure_geometry_keeps_the_original_viewport_gate() {
        assert_eq!(
            detail_geometry(0, 1, viewport()),
            Err(MediaError::InvalidInput)
        );
        assert_eq!(
            detail_geometry(1, 0, viewport()),
            Err(MediaError::InvalidInput)
        );
        for view in [
            ImageViewport {
                width: 0,
                ..viewport()
            },
            ImageViewport {
                height: 4097,
                ..viewport()
            },
            ImageViewport {
                zoom: f64::NAN,
                ..viewport()
            },
            ImageViewport {
                zoom: f64::INFINITY,
                ..viewport()
            },
            ImageViewport {
                zoom: 0.999,
                ..viewport()
            },
            ImageViewport {
                zoom: 64.001,
                ..viewport()
            },
            ImageViewport {
                center_x: -0.001,
                ..viewport()
            },
            ImageViewport {
                center_y: 1.001,
                ..viewport()
            },
            ImageViewport {
                center_y: f64::NAN,
                ..viewport()
            },
        ] {
            assert_eq!(
                detail_geometry(4000, 6000, view),
                Err(MediaError::InvalidInput)
            );
        }
        assert!(
            detail_geometry(
                4000,
                6000,
                ImageViewport {
                    width: 4096,
                    height: 4096,
                    zoom: 64.0,
                    center_x: 0.0,
                    center_y: 1.0,
                }
            )
            .is_ok()
        );
    }
}
