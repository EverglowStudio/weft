#import "WeftMediaMPV.h"
#import <EGL/egl.h>
#import <EGL/eglext.h>
#import <EGL/eglext_angle.h>
#import <GLES3/gl3.h>
#import <limits.h>
#import <math.h>
#import <mpv/client.h>
#import <mpv/render.h>
#import <mpv/render_gl.h>
#import <mpv/stream_cb.h>
#import <pthread.h>
#import <stdatomic.h>
#import <string.h>

// ANGLE shares a single process-wide EGLDisplay for EGL_DEFAULT_DISPLAY.
// Reference-count active WFTMPVNative renderer instances so closing one player
// in a multi-pane session never terminates the shared EGLDisplay underneath a sibling.
static pthread_mutex_t gWFTEGLDisplayLock = PTHREAD_MUTEX_INITIALIZER;
static NSUInteger gWFTEGLDisplayUsers = 0;

// ANGLE sets the host CAMetalLayer's autoresizing mask during surface creation.
// Run surface creation and destruction outside the display lock. MainActor
// awaits start and close asynchronously and must never block on the render queue.
static void WFTPerformWindowSurfaceOperation(dispatch_block_t operation) {
    if ([NSThread isMainThread])
        operation();
    else
        dispatch_sync(dispatch_get_main_queue(), operation);
}

@implementation WFTMPVCancelFlag {
    atomic_bool _cancelled;
}
- (instancetype)init {
    if ((self = [super init]))
        atomic_init(&_cancelled, false);
    return self;
}
- (BOOL)cancelled {
    return atomic_load_explicit(&_cancelled, memory_order_acquire);
}
- (BOOL)cancel {
    return !atomic_exchange_explicit(&_cancelled, true, memory_order_acq_rel);
}
@end

@interface WFTMPVTrack ()
@property(nonatomic, readwrite, copy) NSString *identifier;
@property(nonatomic, readwrite, copy) NSString *kind;
@property(nonatomic, readwrite, copy) NSString *label;
@end
@implementation WFTMPVTrack
@end

@interface WFTMPVSnapshot ()
@property(nonatomic, readwrite) uint64_t generation;
@property(nonatomic, readwrite) uint64_t sequence;
@property(nonatomic, readwrite) BOOL loaded;
@property(nonatomic, readwrite) BOOL restarted;
@property(nonatomic, readwrite) BOOL paused;
@property(nonatomic, readwrite) BOOL buffering;
@property(nonatomic, readwrite) BOOL ended;
@property(nonatomic, readwrite) uint64_t positionMicroseconds;
@property(nonatomic, readwrite, strong, nullable) NSNumber *durationMicroseconds;
@property(nonatomic, readwrite) double rate;
@property(nonatomic, readwrite) uint64_t renderedFrames;
@property(nonatomic, readwrite) int failure;
@property(nonatomic, readwrite) BOOL streamFailure;
@property(nonatomic, readwrite, copy) NSString *container;
@property(nonatomic, readwrite, copy, nullable) NSString *videoCodec;
@property(nonatomic, readwrite, copy, nullable) NSString *audioCodec;
@property(nonatomic, readwrite, copy) NSArray<WFTMPVTrack *> *tracks;
@property(nonatomic, readwrite, copy, nullable) NSString *audioTrack;
@property(nonatomic, readwrite, copy, nullable) NSString *subtitleTrack;
@end
@implementation WFTMPVSnapshot
@end

@interface WFTMPVCloseReport ()
@property(nonatomic, readwrite) BOOL drained;
@property(nonatomic, readwrite) BOOL terminated;
@property(nonatomic, readwrite) int failure;
@property(nonatomic, readwrite) uint64_t failureGeneration;
@property(nonatomic, readwrite) BOOL streamFailure;
@property(nonatomic, readwrite, copy) NSArray<NSNumber *> *errors;
@end
@implementation WFTMPVCloseReport
@end

// SAFETY: mpv owns one retained stream reference from successful open until its
// single close callback. Each invocation also borrows a strong local reference.
// Registration is kept alive separately until terminate_destroy has returned.
static int64_t WFTRead(void *cookie, char *buffer, uint64_t capacity) {
    @autoreleasepool {
        if (!buffer)
            return -1;
        id<WFTMPVStream> stream = (__bridge id<WFTMPVStream>)cookie;
        return [stream readInto:buffer capacity:capacity];
    }
}
static int64_t WFTSeek(void *cookie, int64_t offset) { return [(__bridge id<WFTMPVStream>)cookie seekTo:offset]; }
static int64_t WFTSize(void *cookie) { return [(__bridge id<WFTMPVStream>)cookie streamSize]; }
static void WFTCancel(void *cookie) { [(__bridge id<WFTMPVStream>)cookie cancel]; }
static void WFTClose(void *cookie) {
    @autoreleasepool {
        id<WFTMPVStream> stream = (__bridge_transfer id<WFTMPVStream>)cookie;
        [stream close];
    }
}
static int WFTOpen(void *data, char *uri, mpv_stream_cb_info *info) {
    @autoreleasepool {
        if (!uri || !info)
            return MPV_ERROR_LOADING_FAILED;
        NSString *token = [[NSString alloc] initWithUTF8String:uri];
        if (!token)
            return MPV_ERROR_LOADING_FAILED;
        id<WFTMPVStream> stream = [(__bridge id<WFTMPVStreamProvider>)data openToken:token];
        if (!stream)
            return MPV_ERROR_LOADING_FAILED;
        *info = (mpv_stream_cb_info){
            .cookie = (__bridge_retained void *)stream,
            .read_fn = WFTRead,
            .seek_fn = WFTSeek,
            .size_fn = WFTSize,
            .cancel_fn = WFTCancel,
            .close_fn = WFTClose,
        };
        return 0;
    }
}

// Callbacks are wakeups only. Sources and their owner survive native destruction
// and a subsequent queue barrier; no callback executes render/control reentrantly.
static void WFTWake(void *data) { dispatch_source_merge_data((__bridge dispatch_source_t)data, 1); }
static void *WFTGLProc(void *context, const char *name) {
    (void)context;
    return (void *)eglGetProcAddress(name);
}
static uint64_t WFTMicroseconds(double seconds) {
    if (!isfinite(seconds) || seconds <= 0)
        return 0;
    double value = seconds * 1000000.0;
    return value < (double)UINT64_MAX ? (uint64_t)value : UINT64_MAX;
}
static mpv_node *WFTField(mpv_node *map, const char *key) {
    if (!map || map->format != MPV_FORMAT_NODE_MAP)
        return NULL;
    for (int i = 0; i < map->u.list->num; ++i) {
        if (strcmp(map->u.list->keys[i], key) == 0)
            return &map->u.list->values[i];
    }
    return NULL;
}
static NSString *WFTString(mpv_node *node) {
    if (!node || node->format != MPV_FORMAT_STRING || !node->u.string)
        return nil;
    return [[NSString alloc] initWithBytes:node->u.string
                                    length:strnlen(node->u.string, 512)
                                  encoding:NSUTF8StringEncoding];
}

static char WFTLayerObservation;

@implementation WFTMPVNative {
    CAMetalLayer *_layer;
    id<WFTMPVStreamProvider> _provider;
    void (^_observation)(WFTMPVSnapshot *);
    dispatch_queue_t _control;
    dispatch_queue_t _render;
    dispatch_source_t _events;
    dispatch_source_t _frames;
    dispatch_group_t _sourceDrain;
    // Only the control queue accesses the client API and these playback fields.
    mpv_handle *_mpv;
    NSString *_token;
    uint64_t _generation, _sequence;
    BOOL _loaded, _restarted, _ended, _closing, _observingLayer, _stopped;
    double _stoppedPosition;
    int _failure;
    WFTMPVCloseReport *_closeReport;
    WFTMPVNative *_registrationOwner;
    // The render queue owns EGL handles and unbinds the context before yielding.
    // Only window surface creation and destruction run on main, with no context bound.
    EGLDisplay _display;
    EGLContext _gl;
    EGLSurface _surface;
    mpv_render_context *_renderer;
    atomic_uint_fast64_t _renderGeneration, _renderedGeneration, _renderedFrames;
    atomic_int _renderFailure;
    atomic_bool _redraw;
    BOOL _contextDetached;
    BOOL _desiredMuted;
    double _desiredVolume;
}

static inline __attribute__((always_inline)) void WFTRenderFrame(WFTMPVNative *self,
                                                                __unsafe_unretained id<WFTMPVFrameProbe> probe);

- (instancetype)initWithLayer:(CAMetalLayer *)layer
                     provider:(id<WFTMPVStreamProvider>)provider
                  observation:(void (^)(WFTMPVSnapshot *))observation {
    if ((self = [super init])) {
        _layer = layer;
        _provider = provider;
        _observation = [observation copy];
        _display = EGL_NO_DISPLAY;
        _contextDetached = YES;
        _desiredMuted = NO;
        _desiredVolume = 100.0;
        _gl = EGL_NO_CONTEXT;
        _surface = EGL_NO_SURFACE;
        atomic_init(&_renderGeneration, 0);
        atomic_init(&_renderedGeneration, 0);
        atomic_init(&_renderedFrames, 0);
        atomic_init(&_renderFailure, 0);
        atomic_init(&_redraw, false);
        _control = dispatch_queue_create("weft.mpv.control", DISPATCH_QUEUE_SERIAL);
        _render = dispatch_queue_create("weft.mpv.render", DISPATCH_QUEUE_SERIAL);
        _events = dispatch_source_create(DISPATCH_SOURCE_TYPE_DATA_ADD, 0, 0, _control);
        _frames = dispatch_source_create(DISPATCH_SOURCE_TYPE_DATA_ADD, 0, 0, _render);
        _sourceDrain = dispatch_group_create();
        dispatch_group_t sourceDrain = _sourceDrain;
        dispatch_group_enter(sourceDrain);
        dispatch_group_enter(sourceDrain);
        dispatch_source_set_cancel_handler(_events, ^{
          dispatch_group_leave(sourceDrain);
        });
        dispatch_source_set_cancel_handler(_frames, ^{
          dispatch_group_leave(sourceDrain);
        });
        __weak WFTMPVNative *weakSelf = self;
        dispatch_source_set_event_handler(_events, ^{
          [weakSelf pollEvents];
        });
        // Select once. The inlined normal path has no probe or readback.
        if ([layer conformsToProtocol:@protocol(WFTMPVFrameProbe)]) {
            dispatch_source_set_event_handler(_frames, ^{
              WFTRenderFrame(weakSelf, (id<WFTMPVFrameProbe>)layer);
            });
        } else {
            dispatch_source_set_event_handler(_frames, ^{
              WFTRenderFrame(weakSelf, nil);
            });
        }
        dispatch_resume(_events);
        dispatch_resume(_frames);
        for (NSString *key in @[ @"bounds", @"contentsScale", @"hidden", @"superlayer" ]) {
            [_layer addObserver:self forKeyPath:key options:0 context:&WFTLayerObservation];
        }
        _observingLayer = YES;
    }
    return self;
}

- (void)observeValueForKeyPath:(NSString *)keyPath
                      ofObject:(id)object
                        change:(NSDictionary *)change
                       context:(void *)context {
    if (context != &WFTLayerObservation) {
        [super observeValueForKeyPath:keyPath ofObject:object change:change context:context];
        return;
    }
    atomic_store(&_redraw, true);
    dispatch_source_merge_data(_frames, 1);
}

- (void)removeLayerObservations {
    if (!_observingLayer)
        return;
    for (NSString *key in @[ @"bounds", @"contentsScale", @"hidden", @"superlayer" ]) {
        [_layer removeObserver:self forKeyPath:key context:&WFTLayerObservation];
    }
    _observingLayer = NO;
}

- (void)dealloc {
    // A live registration retains self; deinit never implicitly blocks on mpv.
    [self removeLayerObservations];
    dispatch_source_cancel(_events);
    dispatch_source_cancel(_frames);
}

- (void)startWithCompletion:(void (^)(int))completion {
    dispatch_async(_control, ^{
      if (self->_closing || self->_mpv) {
          completion(MPV_ERROR_INVALID_PARAMETER);
          return;
      }
      // Self-retention is deliberate: forgetting a live owner can leak, but
      // never leaves mpv holding callback pointers into deallocated Swift/ObjC.
      self->_registrationOwner = self;
      self->_mpv = mpv_create();
      if (!self->_mpv) {
          completion(MPV_ERROR_NOMEM);
          return;
      }
      // The fixed MPVKit Catalyst/Simulator binaries disable Lua and JavaScript.
      // Lua-only ytdl/osc options are absent; all configured options stay required.
      const char *options[][2] = {
          {"config", "no"},
          {"load-scripts", "no"},
          {"input-default-bindings", "no"},
          {"input-vo-keyboard", "no"},
          {"input-terminal", "no"},
          {"terminal", "no"},
          {"autoload-files", "no"},
          {"access-references", "no"},
          {"audio-file-auto", "no"},
          {"sub-auto", "no"},
          {"cover-art-auto", "no"},
          {"demuxer-lavf-propagate-opts", "no"},
          {"demuxer-lavf-o", "protocol_whitelist=weft-media"},
          {"vo", "libmpv"},
          {"idle", "yes"},
          {"keep-open", "yes"},
          {"pause", "yes"},
          {"video-sync", "audio"},
          {"hwdec", "videotoolbox-copy"},
          {"vd-lavc-threads", "2"},
          {"ad-lavc-threads", "2"},
          {"cache", "yes"},
          {"cache-secs", "2"},
          {"demuxer-readahead-secs", "2"},
          {"demuxer-max-bytes", "8388608"},
          {"demuxer-max-back-bytes", "1048576"},
          {"hr-seek", "yes"},
          {"hr-seek-framedrop", "no"},
      };
      for (NSUInteger i = 0; i < sizeof(options) / sizeof(options[0]); ++i) {
          int status = mpv_set_option_string(self->_mpv, options[i][0], options[i][1]);
          if (status < 0) {
              completion(status);
              return;
          }
      }
      int status = mpv_stream_cb_add_ro(self->_mpv, "weft-media", (__bridge void *)self->_provider, WFTOpen);
      if (status >= 0)
          status = mpv_initialize(self->_mpv);
      if (status >= 0) {
          int muteFlag = self->_desiredMuted ? 1 : 0;
          status = mpv_set_property(self->_mpv, "mute", MPV_FORMAT_FLAG, &muteFlag);
          if (status >= 0) {
              double vol = self->_desiredVolume;
              status = mpv_set_property(self->_mpv, "volume", MPV_FORMAT_DOUBLE, &vol);
          }
      }
      if (status < 0) {
          completion(status);
          return;
      }
      mpv_set_wakeup_callback(self->_mpv, WFTWake, (__bridge void *)self->_events);
      const char *properties[] = {"time-pos", "pause", "paused-for-cache", "eof-reached", "aid", "sid", "speed"};
      for (NSUInteger i = 0; i < sizeof(properties) / sizeof(properties[0]); ++i) {
          status = mpv_observe_property(self->_mpv, i + 1, properties[i], MPV_FORMAT_NONE);
          if (status < 0) {
              completion(status);
              return;
          }
      }
      mpv_handle *handle = self->_mpv;
      dispatch_async(self->_render, ^{
        int renderStatus = [self createRenderer:handle];
        dispatch_async(self->_control, ^{
          completion(renderStatus);
        });
      });
    });
}

- (int)createRenderer:(mpv_handle *)handle {
    const EGLint displayAttributes[] = {
        EGL_PLATFORM_ANGLE_TYPE_ANGLE,
        EGL_PLATFORM_ANGLE_TYPE_METAL_ANGLE,
        EGL_PLATFORM_ANGLE_DEVICE_TYPE_ANGLE,
        EGL_PLATFORM_ANGLE_DEVICE_TYPE_HARDWARE_ANGLE,
        EGL_NONE,
    };
    PFNEGLGETPLATFORMDISPLAYEXTPROC getDisplay =
        (PFNEGLGETPLATFORMDISPLAYEXTPROC)eglGetProcAddress("eglGetPlatformDisplayEXT");
    if (!getDisplay)
        return MPV_ERROR_UNSUPPORTED;
    pthread_mutex_lock(&gWFTEGLDisplayLock);
    EGLDisplay display = getDisplay(EGL_PLATFORM_ANGLE_ANGLE, EGL_DEFAULT_DISPLAY, displayAttributes);
    if (display == EGL_NO_DISPLAY || (gWFTEGLDisplayUsers == 0 && !eglInitialize(display, NULL, NULL))) {
        pthread_mutex_unlock(&gWFTEGLDisplayLock);
        return MPV_ERROR_VO_INIT_FAILED;
    }
    gWFTEGLDisplayUsers += 1;
    _display = display;
    pthread_mutex_unlock(&gWFTEGLDisplayLock);
    const EGLint configAttributes[] = {
        EGL_SURFACE_TYPE,
        EGL_WINDOW_BIT,
        EGL_RENDERABLE_TYPE,
        EGL_OPENGL_ES3_BIT,
        EGL_RED_SIZE,
        8,
        EGL_GREEN_SIZE,
        8,
        EGL_BLUE_SIZE,
        8,
        EGL_ALPHA_SIZE,
        8,
        EGL_NONE,
    };
    EGLConfig config;
    EGLint count = 0;
    if (!eglChooseConfig(_display, configAttributes, &config, 1, &count) || count != 1 ||
        !eglBindAPI(EGL_OPENGL_ES_API))
        return MPV_ERROR_VO_INIT_FAILED;
    const EGLint contextAttributes[] = {EGL_CONTEXT_CLIENT_VERSION, 3, EGL_NONE};
    _gl = eglCreateContext(_display, config, EGL_NO_CONTEXT, contextAttributes);
    CAMetalLayer *layer = _layer;
    __block EGLSurface surface = EGL_NO_SURFACE;
    WFTPerformWindowSurfaceOperation(^{
      surface = eglCreateWindowSurface(display, config, (__bridge EGLNativeWindowType)layer, NULL);
    });
    _surface = surface;
    if (_gl == EGL_NO_CONTEXT || _surface == EGL_NO_SURFACE)
        return MPV_ERROR_VO_INIT_FAILED;
    if (!eglMakeCurrent(_display, _surface, _surface, _gl))
        return MPV_ERROR_VO_INIT_FAILED;
    _contextDetached = NO;
    mpv_opengl_init_params init = {.get_proc_address = WFTGLProc, .get_proc_address_ctx = NULL};
    mpv_render_param params[] = {
        {MPV_RENDER_PARAM_API_TYPE, (void *)MPV_RENDER_API_TYPE_OPENGL},
        {MPV_RENDER_PARAM_OPENGL_INIT_PARAMS, &init},
        {MPV_RENDER_PARAM_INVALID, NULL},
    };
    int status = mpv_render_context_create(&_renderer, handle, params);
    if (status >= 0)
        mpv_render_context_set_update_callback(_renderer, WFTWake, (__bridge void *)_frames);
    if (!eglMakeCurrent(_display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT))
        return MPV_ERROR_VO_INIT_FAILED;
    _contextDetached = YES;
    return status;
}

static inline __attribute__((always_inline)) void WFTRenderFrame(WFTMPVNative *self,
                                                                __unsafe_unretained id<WFTMPVFrameProbe> probe) {
    if (!self)
        return;
    @autoreleasepool {
        if (!self->_renderer || atomic_load_explicit(&self->_renderFailure, memory_order_acquire) < 0)
            return;
        if (!eglMakeCurrent(self->_display, self->_surface, self->_surface, self->_gl)) {
            atomic_store(&self->_renderFailure, MPV_ERROR_VO_INIT_FAILED);
            dispatch_source_merge_data(self->_events, 1);
            return;
        }
        self->_contextDetached = NO;
        uint64_t flags = mpv_render_context_update(self->_renderer);
        BOOL redraw = atomic_exchange(&self->_redraw, false);
        if ((flags & MPV_RENDER_UPDATE_FRAME) || redraw) {
            CGSize bounds = self->_layer.bounds.size;
            CGFloat scale = self->_layer.contentsScale;
            double expectedWidth = bounds.width * scale;
            double expectedHeight = bounds.height * scale;
            BOOL visible = self->_layer.superlayer != nil && !self->_layer.hidden && isfinite(expectedWidth) &&
                           isfinite(expectedHeight) && expectedWidth >= 1 && expectedHeight >= 1 &&
                           expectedWidth <= INT_MAX && expectedHeight <= INT_MAX;
            uint64_t generation = atomic_load(&self->_renderGeneration);
            int status;
            if (visible) {
                // ANGLE Metal acquires/resizes the drawable on a real draw.
                // Its queried size can remain zero from surface creation, and
                // a zero-area clear returns before drawable acquisition. Use
                // the same layer pixel geometry as ANGLE's resize calculation
                // so mpv's draw can reach that acquisition path.
                int width = (int)expectedWidth, height = (int)expectedHeight;
                mpv_opengl_fbo fbo = {.fbo = 0, .w = width, .h = height, .internal_format = GL_RGBA8};
                int flip = 1;
                mpv_render_param params[] = {
                    {MPV_RENDER_PARAM_OPENGL_FBO, &fbo},
                    {MPV_RENDER_PARAM_FLIP_Y, &flip},
                    {MPV_RENDER_PARAM_INVALID, NULL},
                };
                if (probe)
                    [probe beginFrame];
                status = mpv_render_context_render(self->_renderer, params);
                if (probe && status >= 0 && (flags & MPV_RENDER_UPDATE_FRAME) && generation &&
                    generation == atomic_load(&self->_renderGeneration) && probe.acquiredDrawable) {
                    // Read the actual draw target before ANGLE hands it to Metal.
                    // Reset pack offsets so a single RGBA pixel fits the stack buffer.
                    GLubyte pixel[4] = {0};
                    glBindFramebuffer(GL_READ_FRAMEBUFFER, 0);
                    glBindBuffer(GL_PIXEL_PACK_BUFFER, 0);
                    glPixelStorei(GL_PACK_SKIP_ROWS, 0);
                    glPixelStorei(GL_PACK_SKIP_PIXELS, 0);
                    glReadPixels(width / 2, height / 2, 1, 1, GL_RGBA, GL_UNSIGNED_BYTE, pixel);
                    if (glGetError() == GL_NO_ERROR)
                        [probe sampleGeneration:generation red:pixel[0] green:pixel[1] blue:pixel[2]];
                }
                if (status >= 0 && !eglSwapBuffers(self->_display, self->_surface))
                    status = MPV_ERROR_VO_INIT_FAILED;
                if (status >= 0) {
                    mpv_render_context_report_swap(self->_renderer);
                    if ((flags & MPV_RENDER_UPDATE_FRAME) && generation &&
                        generation == atomic_load(&self->_renderGeneration)) {
                        atomic_store(&self->_renderedGeneration, generation);
                        atomic_fetch_add(&self->_renderedFrames, 1);
                    }
                }
            } else {
                // An unattached/zero-size layer must still service mpv updates.
                // A skipped render never produces a frame-available observation.
                int skip = 1;
                mpv_render_param params[] = {{MPV_RENDER_PARAM_SKIP_RENDERING, &skip},
                                             {MPV_RENDER_PARAM_INVALID, NULL}};
                status = mpv_render_context_render(self->_renderer, params);
            }
            if (status < 0)
                atomic_store(&self->_renderFailure, status);
            dispatch_source_merge_data(self->_events, 1);
        }
        if (!eglMakeCurrent(self->_display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT)) {
            atomic_store(&self->_renderFailure, MPV_ERROR_VO_INIT_FAILED);
            dispatch_source_merge_data(self->_events, 1);
        } else {
            self->_contextDetached = YES;
        }
    }
}

- (int)setString:(const char *)name value:(NSString *)value {
    return mpv_set_property_string(_mpv, name, value.UTF8String);
}
- (NSString *)stringProperty:(const char *)name {
    char *value = mpv_get_property_string(_mpv, name);
    if (!value)
        return nil;
    NSString *result = [[NSString alloc] initWithBytes:value length:strnlen(value, 512) encoding:NSUTF8StringEncoding];
    mpv_free(value);
    return result;
}
- (BOOL)flagProperty:(const char *)name {
    int value = 0;
    return mpv_get_property(_mpv, name, MPV_FORMAT_FLAG, &value) >= 0 && value;
}
- (double)doubleProperty:(const char *)name defaultValue:(double)fallback {
    double value = fallback;
    return mpv_get_property(_mpv, name, MPV_FORMAT_DOUBLE, &value) >= 0 && isfinite(value) ? value : fallback;
}
- (BOOL)validTrack:(NSString *)track {
    if (!track)
        return YES;
    if (track.length == 0 || track.length > 19)
        return NO;
    return
        [track rangeOfCharacterFromSet:[[NSCharacterSet decimalDigitCharacterSet] invertedSet]].location == NSNotFound;
}

- (void)stopGeneration:(uint64_t)generation completion:(void (^)(int))completion {
    dispatch_async(_control, ^{
      if (!self->_mpv || self->_closing || self->_generation != generation || self->_stopped) {
          completion(0);
          return;
      }
      // Preserve errors already emitted by this load. A typed Rust
      // invalidation is not evidence that an earlier END_FILE shared its cause.
      [self pollEvents];
      self->_stoppedPosition = [self doubleProperty:"time-pos" defaultValue:0];
      atomic_store(&self->_renderGeneration, 0);
      const char *stop[] = {"stop", NULL};
      int status = mpv_command(self->_mpv, stop);
      if (status < 0)
          self->_failure = status;
      else
          self->_stopped = YES;
      self->_loaded = self->_restarted = NO;
      // The command has set mpv's stop intent before the waiting read may
      // return an error. mpv's own cancel callback can wake that read meanwhile.
      completion(status);
      [self pollEvents];
    });
}

- (void)applyToken:(NSString *)token
        generation:(uint64_t)generation
          sequence:(uint64_t)sequence
           playing:(BOOL)playing
          position:(NSNumber *)position
              rate:(double)rate
             audio:(NSString *)audio
          subtitle:(NSString *)subtitle
        completion:(void (^)(int))completion {
    dispatch_async(_control, ^{
      if (!self->_mpv || self->_closing || !isfinite(rate) || rate <= 0 || ![self validTrack:audio] ||
          ![self validTrack:subtitle]) {
          completion(MPV_ERROR_INVALID_PARAMETER);
          return;
      }
      int status = 0;
      BOOL reload = ![self->_token isEqualToString:token];
      double start = position ? position.unsignedLongLongValue / 1000000.0 :
          (self->_stopped ? self->_stoppedPosition : [self doubleProperty:"time-pos" defaultValue:0]);
      if (reload) {
          atomic_store(&self->_renderGeneration, 0);
          const char *stop[] = {"stop", NULL};
          status = mpv_command(self->_mpv, stop);
          // Stop completes before publishing a new token. Drain the old event
          // batch so an old END_FILE/PLAYBACK_RESTART cannot label the new load.
          while (mpv_wait_event(self->_mpv, 0)->event_id != MPV_EVENT_NONE) {
          }
          self->_loaded = self->_restarted = self->_ended = NO;
          self->_failure = 0;
          self->_stopped = NO;
          self->_token = token;
      }
      self->_generation = generation;
      self->_sequence = sequence;
      if (status >= 0)
          status = [self setString:"pause" value:playing ? @"no" : @"yes"];
      double speed = rate;
      if (status >= 0)
          status = mpv_set_property(self->_mpv, "speed", MPV_FORMAT_DOUBLE, &speed);
      if (status >= 0)
          status = [self setString:"aid" value:audio ?: @"auto"];
      if (status >= 0)
          status = [self setString:"sid" value:subtitle ?: @"no"];
      if (status >= 0 && reload) {
          NSString *startOption = [NSString stringWithFormat:@"start=%.6f", start];
          const char *load[] = {"loadfile", token.UTF8String, "replace", "-1", startOption.UTF8String, NULL};
          status = mpv_command(self->_mpv, load);
      }
      if (status < 0)
          self->_failure = status;
      completion(status);
      [self pollEvents];
    });
}

- (NSArray<WFTMPVTrack *> *)tracks {
    mpv_node node = {0};
    if (mpv_get_property(_mpv, "track-list", MPV_FORMAT_NODE, &node) < 0)
        return @[];
    NSMutableArray<WFTMPVTrack *> *tracks = [NSMutableArray array];
    if (node.format == MPV_FORMAT_NODE_ARRAY) {
        if (node.u.list->num > 64)
            _failure = MPV_ERROR_UNSUPPORTED;
        for (int i = 0; i < MIN(node.u.list->num, 64); ++i) {
            mpv_node *map = &node.u.list->values[i];
            mpv_node *identifier = WFTField(map, "id");
            NSString *kind = WFTString(WFTField(map, "type"));
            if ((![kind isEqualToString:@"audio"] && ![kind isEqualToString:@"sub"]) || !identifier ||
                identifier->format != MPV_FORMAT_INT64)
                continue;
            WFTMPVTrack *track = [WFTMPVTrack new];
            track.identifier = [NSString stringWithFormat:@"%lld", (long long)identifier->u.int64];
            track.kind = kind;
            NSString *label = WFTString(WFTField(map, "title")) ?: WFTString(WFTField(map, "lang"));
            label = [[label componentsSeparatedByCharactersInSet:[NSCharacterSet controlCharacterSet]]
                componentsJoinedByString:@""];
            track.label = label.length ? label : track.identifier;
            [tracks addObject:track];
        }
    }
    mpv_free_node_contents(&node);
    return tracks;
}

- (void)pollEvents {
    @autoreleasepool {
        if (!_mpv || _closing)
            return;
        for (NSUInteger i = 0; i < 64; ++i) {
            mpv_event *event = mpv_wait_event(_mpv, 0);
            if (event->event_id == MPV_EVENT_NONE)
                break;
            if (event->event_id == MPV_EVENT_FILE_LOADED) {
                _loaded = YES;
                atomic_store(&_renderGeneration, _generation);
            } else if (event->event_id == MPV_EVENT_PLAYBACK_RESTART && _loaded) {
                _restarted = YES;
            } else if (event->event_id == MPV_EVENT_END_FILE) {
                mpv_event_end_file *end = event->data;
                if (end->reason == MPV_END_FILE_REASON_EOF)
                    _ended = YES;
                else if (end->reason == MPV_END_FILE_REASON_ERROR) {
                    // END_FILE's approximate error does not identify a stream
                    // callback or prove that Rust already retained this cause.
                    _failure = end->error;
                }
            } else if (event->event_id == MPV_EVENT_QUEUE_OVERFLOW || event->event_id == MPV_EVENT_SHUTDOWN) {
                _failure = MPV_ERROR_EVENT_QUEUE_FULL;
            }
            if (i == 63)
                dispatch_source_merge_data(_events, 1);
        }
        if (!_token)
            return;
        WFTMPVSnapshot *snapshot = [WFTMPVSnapshot new];
        snapshot.generation = _generation;
        snapshot.sequence = _sequence;
        snapshot.loaded = _loaded;
        snapshot.restarted = _restarted;
        snapshot.paused = [self flagProperty:"pause"];
        snapshot.buffering = [self flagProperty:"paused-for-cache"];
        snapshot.ended = _ended || [self flagProperty:"eof-reached"];
        snapshot.positionMicroseconds = WFTMicroseconds([self doubleProperty:"time-pos" defaultValue:0]);
        double duration = [self doubleProperty:"duration" defaultValue:-1];
        snapshot.durationMicroseconds = duration >= 0 ? @(WFTMicroseconds(duration)) : nil;
        snapshot.rate = [self doubleProperty:"speed" defaultValue:1];
        snapshot.container = [self stringProperty:"file-format"] ?: @"unknown";
        snapshot.videoCodec = [self stringProperty:"video-codec"];
        snapshot.audioCodec = [self stringProperty:"audio-codec-name"];
        snapshot.tracks = _loaded ? [self tracks] : @[];
        NSString *audio = [self stringProperty:"aid"];
        NSString *subtitle = [self stringProperty:"sid"];
        snapshot.audioTrack = [self validTrack:audio] ? audio : nil;
        snapshot.subtitleTrack = [self validTrack:subtitle] ? subtitle : nil;
        snapshot.renderedFrames = atomic_load(&_renderedGeneration) == _generation ? atomic_load(&_renderedFrames) : 0;
        int renderFailure = atomic_load(&_renderFailure);
        snapshot.failure = _failure < 0 ? _failure : renderFailure;
        snapshot.streamFailure = NO; // No public mpv evidence confirms shared read-error causality.
        _observation(snapshot);
    }
}

- (BOOL)releaseEGL:(NSMutableArray<NSNumber *> *)errors {
    if (!_contextDetached) {
        // A failed unbind may leave the context current on a different GCD
        // worker. Its destruction cannot be claimed complete on this thread.
        [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
        return NO;
    }
    BOOL drained = YES;
    if (_display != EGL_NO_DISPLAY) {
        if (!eglMakeCurrent(_display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT)) {
            [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
            drained = NO;
        }
        if (_surface != EGL_NO_SURFACE) {
            EGLDisplay display = _display;
            EGLSurface surface = _surface;
            __block EGLBoolean destroyed = EGL_FALSE;
            WFTPerformWindowSurfaceOperation(^{
              destroyed = eglDestroySurface(display, surface);
            });
            if (!destroyed) {
                [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                drained = NO;
            } else
                _surface = EGL_NO_SURFACE;
        }
        if (_gl != EGL_NO_CONTEXT) {
            if (!eglDestroyContext(_display, _gl)) {
                [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                drained = NO;
            } else
                _gl = EGL_NO_CONTEXT;
        }
        pthread_mutex_lock(&gWFTEGLDisplayLock);
        BOOL shouldTerminate = NO;
        if (gWFTEGLDisplayUsers > 0) {
            gWFTEGLDisplayUsers -= 1;
            shouldTerminate = (gWFTEGLDisplayUsers == 0);
        }
        BOOL terminated = YES;
        if (shouldTerminate) {
            terminated = (eglTerminate(_display) == EGL_TRUE);
        }
        pthread_mutex_unlock(&gWFTEGLDisplayLock);
        if (!terminated) {
            [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
            drained = NO;
        } else {
            _display = EGL_NO_DISPLAY;
        }
        if (!eglReleaseThread()) {
            [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
            drained = NO;
        }
    }
    return drained;
}

- (void)setAudioMuted:(BOOL)muted volume:(double)volume completion:(void (^)(int))completion {
    dispatch_async(_control, ^{
      if (self->_closing) {
          completion(MPV_ERROR_INVALID_PARAMETER);
          return;
      }
      double clamped = isfinite(volume) ? fmin(100.0, fmax(0.0, volume)) : 100.0;
      self->_desiredMuted = muted;
      self->_desiredVolume = clamped;
      if (!self->_mpv) {
          completion(0);
          return;
      }
      int muteFlag = muted ? 1 : 0;
      int status = mpv_set_property(self->_mpv, "mute", MPV_FORMAT_FLAG, &muteFlag);
      if (status >= 0) {
          double vol = clamped;
          status = mpv_set_property(self->_mpv, "volume", MPV_FORMAT_DOUBLE, &vol);
      }
      completion(status);
    });
}

- (void)readAudioStateWithCompletion:(void (^)(BOOL, double))completion {
    dispatch_async(_control, ^{
      if (!self->_mpv) {
          completion(self->_desiredMuted, self->_desiredVolume);
          return;
      }
      BOOL muted = [self flagProperty:"mute"];
      double vol = [self doubleProperty:"volume" defaultValue:self->_desiredVolume];
      completion(muted, vol);
    });
}

- (void)closeWithCompletion:(void (^)(WFTMPVCloseReport *))completion {
    dispatch_async(_control, ^{
      if (self->_closeReport) {
          completion(self->_closeReport);
          return;
      }
      [self pollEvents];
      self->_closing = YES;
      [self removeLayerObservations];
      atomic_store(&self->_renderGeneration, 0);
      if (self->_mpv)
          mpv_set_wakeup_callback(self->_mpv, NULL, NULL);
      dispatch_async(self->_render, ^{
        NSMutableArray<NSNumber *> *errors = [NSMutableArray array];
        BOOL drained = YES;
        BOOL boundHere = NO;
        if (self->_renderer) {
            if (!eglMakeCurrent(self->_display, self->_surface, self->_surface, self->_gl)) {
                [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                drained = NO;
            } else {
                self->_contextDetached = NO;
                boundHere = YES;
                mpv_render_context_set_update_callback(self->_renderer, NULL, NULL);
                // Finish actual submitted GPU work before releasing render
                // resources. mpv owns audio/decoder shutdown below.
                glFinish();
                if (glGetError() != GL_NO_ERROR) {
                    [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                    drained = NO;
                }
                mpv_render_context_free(self->_renderer);
                self->_renderer = NULL;
                glFinish();
                if (glGetError() != GL_NO_ERROR) {
                    [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                    drained = NO;
                }
            }
        }
        if (!self->_renderer && self->_display != EGL_NO_DISPLAY) {
            if ((!self->_contextDetached && !boundHere) ||
                !eglMakeCurrent(self->_display, EGL_NO_SURFACE, EGL_NO_SURFACE, EGL_NO_CONTEXT)) {
                [errors addObject:@(MPV_ERROR_VO_INIT_FAILED)];
                drained = NO;
            } else {
                self->_contextDetached = YES;
            }
        }
        BOOL rendererFreed = self->_renderer == NULL;
        dispatch_async(self->_control, ^{
          // Never destroy mpv with a live render context. On context loss,
          // retain the native registration and return an incomplete receipt.
          if (rendererFreed && self->_mpv) {
              mpv_terminate_destroy(self->_mpv);
              self->_mpv = NULL;
          }
          dispatch_async(self->_render, ^{
            // EGL outlives the render context and the terminated mpv core.
            // No render call waits for this control -> render handoff.
            BOOL eglDrained = rendererFreed ? [self releaseEGL:errors] : NO;
            dispatch_async(self->_control, ^{
              dispatch_source_cancel(self->_events);
              dispatch_source_cancel(self->_frames);
              dispatch_group_notify(self->_sourceDrain, self->_control, ^{
                WFTMPVCloseReport *report = [WFTMPVCloseReport new];
                report.drained = drained && eglDrained && rendererFreed && !self->_mpv;
                report.terminated = rendererFreed && !self->_mpv;
                int renderFailure = atomic_load(&self->_renderFailure);
                report.failure = self->_failure < 0 ? self->_failure : renderFailure;
                report.failureGeneration = self->_generation;
                report.streamFailure = NO;
                report.errors = [errors copy];
                self->_closeReport = report;
                if (report.drained) {
                    self->_provider = nil;
                    self->_layer = nil;
                    self->_observation = nil;
                    self->_registrationOwner = nil;
                }
                completion(report);
              });
            });
          });
        });
      });
    });
}
@end
