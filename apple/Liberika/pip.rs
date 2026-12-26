//! Same-player SDR sample-buffer output. Only a retained layer crosses the UI
//! boundary. All capture, pixel conversion and queue operations run on the pump.
use super::*;
use objc2::{
    class,
    encode::{Encoding, RefEncode},
    msg_send,
    runtime::AnyObject,
    sel,
};
use std::{ffi::c_void, ptr};

type Ref = *mut c_void;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Time {
    value: i64,
    scale: i32,
    flags: u32,
    epoch: i64,
}

#[repr(C)]
struct Timing {
    duration: Time,
    presentation: Time,
    decode: Time,
}

enum Completion {}
// SAFETY: nullable Objective-C completion block, always passed as nil.
unsafe impl RefEncode for Completion {
    const ENCODING_REF: Encoding = Encoding::Block;
}

enum Sample {}
// SAFETY: CMSampleBufferRef is a pointer to this opaque CoreMedia struct.
unsafe impl RefEncode for Sample {
    const ENCODING_REF: Encoding =
        Encoding::Pointer(&Encoding::Struct("opaqueCMSampleBuffer", &[]));
}

#[link(name = "AVFoundation", kind = "framework")]
unsafe extern "C" {}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFRelease(value: *const c_void);
    fn CFDictionarySetValue(dict: Ref, key: Ref, value: Ref);
    fn CFArrayGetValueAtIndex(array: Ref, index: isize) -> Ref;
    static kCFBooleanTrue: Ref;
}

#[link(name = "CoreVideo", kind = "framework")]
unsafe extern "C" {
    static kCVPixelBufferIOSurfacePropertiesKey: Ref;
    fn CVPixelBufferCreate(
        allocator: Ref,
        width: usize,
        height: usize,
        format: u32,
        attrs: Ref,
        out: *mut Ref,
    ) -> i32;
    fn CVPixelBufferLockBaseAddress(buffer: Ref, flags: usize) -> i32;
    fn CVPixelBufferGetBaseAddress(buffer: Ref) -> Ref;
    fn CVPixelBufferGetBytesPerRow(buffer: Ref) -> usize;
    fn CVPixelBufferUnlockBaseAddress(buffer: Ref, flags: usize) -> i32;
}

#[link(name = "CoreMedia", kind = "framework")]
unsafe extern "C" {
    static kCMSampleAttachmentKey_DisplayImmediately: Ref;
    fn CMVideoFormatDescriptionCreateForImageBuffer(
        allocator: Ref,
        image: Ref,
        out: *mut Ref,
    ) -> i32;
    fn CMSampleBufferCreateReadyWithImageBuffer(
        allocator: Ref,
        image: Ref,
        format: Ref,
        timing: *const Timing,
        out: *mut Ref,
    ) -> i32;
    fn CMSampleBufferGetSampleAttachmentsArray(sample: Ref, create: u8) -> Ref;
}

// Each successful Create call transfers one reference to this scope.
struct Owned(Ref);
impl Owned {
    fn new(value: Ref) -> MediaResult<Self> {
        if value.is_null() {
            Err(MediaError::Backend)
        } else {
            Ok(Self(value))
        }
    }

    fn create(f: impl FnOnce(*mut Ref) -> i32) -> MediaResult<Self> {
        let mut value = ptr::null_mut();
        if f(&mut value) != 0 {
            return Err(MediaError::Backend);
        }
        Self::new(value)
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: only non-null +1 objects are wrapped.
        unsafe { CFRelease(self.0) }
    }
}

fn sample(rgba: &[u8], width: usize, height: usize, pts: Duration) -> MediaResult<Owned> {
    if width == 0 || height == 0 || width > 640 || height > 640 || rgba.len() != width * height * 4
    {
        return Err(MediaError::InvalidInput);
    }
    let null = ptr::null_mut();
    // SAFETY: use retaining Foundation dictionaries. CoreVideo copies and
    // augments the IOSurface properties. NSDictionary bridges to CFDictionary.
    unsafe {
        let surface: Retained<AnyObject> = msg_send![class!(NSDictionary), new];
        let attrs: Retained<AnyObject> = msg_send![class!(NSDictionary),
            dictionaryWithObject: &*surface, forKey: kCVPixelBufferIOSurfacePropertiesKey.cast::<AnyObject>()];

        let image = Owned::create(|out| {
            CVPixelBufferCreate(
                null,
                width,
                height,
                u32::from_be_bytes(*b"BGRA"),
                Retained::as_ptr(&attrs).cast_mut().cast(),
                out,
            )
        })?;
        if CVPixelBufferLockBaseAddress(image.0, 0) != 0 {
            return Err(MediaError::Backend);
        }
        let base = CVPixelBufferGetBaseAddress(image.0).cast::<u8>();
        let stride = CVPixelBufferGetBytesPerRow(image.0);
        let valid = !base.is_null() && stride >= width * 4;
        if valid {
            // SAFETY: freshly allocated packed BGRA, exclusively locked. Write
            // just the active pixels of each row, never the alignment padding.
            for (y, row) in rgba.chunks_exact(width * 4).enumerate() {
                let dst = std::slice::from_raw_parts_mut(base.add(y * stride), width * 4);
                for (out, pixel) in dst
                    .as_chunks_mut::<4>()
                    .0
                    .iter_mut()
                    .zip(row.as_chunks::<4>().0)
                {
                    out.copy_from_slice(&[pixel[2], pixel[1], pixel[0], pixel[3]]);
                }
            }
        }
        if CVPixelBufferUnlockBaseAddress(image.0, 0) != 0 || !valid {
            return Err(MediaError::Backend);
        }
        let format =
            Owned::create(|out| CMVideoFormatDescriptionCreateForImageBuffer(null, image.0, out))?;
        let timing = Timing {
            duration: Time::default(),
            decode: Time::default(),
            presentation: Time {
                value: pts.as_micros() as i64,
                scale: 1_000_000,
                flags: 1,
                epoch: 0,
            },
        };
        let sample = Owned::create(|out| {
            CMSampleBufferCreateReadyWithImageBuffer(null, image.0, format.0, &timing, out)
        })?;
        // The presenter already schedules against audio. Do not schedule a
        // second time against AVFoundation's unrelated host timebase.
        let attachments = CMSampleBufferGetSampleAttachmentsArray(sample.0, 1);
        if attachments.is_null() {
            return Err(MediaError::Backend);
        }
        let dict = CFArrayGetValueAtIndex(attachments, 0);
        CFDictionarySetValue(
            dict,
            kCMSampleAttachmentKey_DisplayImmediately,
            kCFBooleanTrue,
        );
        Ok(sample)
    }
}

pub(super) struct Sink {
    layer: Retained<AnyObject>,
    renderer: Retained<AnyObject>,
    #[cfg(all(test, target_os = "macos"))]
    pub(super) checksum: std::sync::atomic::AtomicU64,
}

// SAFETY: only retain/release cross threads for the immutable layer reference.
// AVSampleBufferVideoRenderer supports background enqueue. The pump is the
// sole writer and never uses the layer's legacy enqueue API.
unsafe impl Send for Sink {}
unsafe impl Sync for Sink {}

impl Sink {
    pub fn new() -> MediaResult<Self> {
        // SAFETY: these are AVSampleBufferDisplayLayer selectors. Resolve the
        // background renderer only where it exists (iOS/tvOS 17, macOS 14).
        unsafe {
            let layer: Retained<AnyObject> = msg_send![class!(AVSampleBufferDisplayLayer), new];
            let supported: bool =
                msg_send![&*layer, respondsToSelector: sel!(sampleBufferRenderer)];
            if !supported {
                return Err(MediaError::Unsupported);
            }
            let renderer: Retained<AnyObject> = msg_send![&*layer, sampleBufferRenderer];
            Ok(Self {
                layer,
                renderer,
                #[cfg(all(test, target_os = "macos"))]
                checksum: Default::default(),
            })
        }
    }

    pub fn export(&self) -> u64 {
        Retained::into_raw(self.layer.clone()) as u64
    }

    pub fn flush(&self) {
        // SAFETY: the renderer is retained for this call, and accepts nil completion.
        unsafe {
            let _: () = msg_send![&*self.renderer, flushWithRemovalOfDisplayedImage: true, completionHandler: ptr::null_mut::<Completion>()];
        }
    }

    pub fn push(&self, runtime: &mut PresenterRuntime, size: (u32, u32)) -> MediaResult<bool> {
        // SAFETY: readiness is queried before allocating a frame. Enqueue takes
        // its own reference to the sample, which owns its pixel buffer.
        unsafe {
            let status: isize = msg_send![&*self.renderer, status];
            if status == 2 {
                self.flush();
                return Ok(false);
            }
            let ready: bool = msg_send![&*self.renderer, isReadyForMoreMediaData];
            if !ready {
                return Ok(false);
            }
            let (w, h) = size;
            let Some(rgba) = backend(runtime.capture_frame_rgba_with_danmaku(w, h))? else {
                return Ok(false);
            };
            let frame = sample(
                &rgba,
                w as usize,
                h as usize,
                runtime.runtime_snapshot().media_time,
            )?;
            let _: () = msg_send![&*self.renderer, enqueueSampleBuffer: frame.0.cast::<Sample>()];
            #[cfg(all(test, target_os = "macos"))]
            self.checksum.store(
                rgba.iter().map(|v| *v as u64).sum(),
                std::sync::atomic::Ordering::Relaxed,
            );
            Ok(true)
        }
    }
}

// Preserve video aspect ratio, capped at 640 pixels on the long edge.
pub(super) fn size(width: u32, height: u32) -> (u32, u32) {
    let edge = width.max(height).max(640);
    let bounded = |n: u32| ((n as u64 * 640 / edge as u64) as u32 & !1).max(2);
    (bounded(width), bounded(height))
}
