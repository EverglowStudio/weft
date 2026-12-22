#import <Foundation/Foundation.h>
#import <QuartzCore/CAMetalLayer.h>

NS_ASSUME_NONNULL_BEGIN

/// Internal native transport. These callbacks never call an mpv API.
@protocol WFTMPVStream <NSObject>
- (int64_t)readInto:(void *)buffer capacity:(uint64_t)capacity NS_SWIFT_NAME(read(into:capacity:));
- (int64_t)seekTo:(int64_t)offset NS_SWIFT_NAME(seek(to:));
- (int64_t)streamSize;
- (void)cancel;
- (void)close;
@end

@protocol WFTMPVStreamProvider <NSObject>
- (nullable id<WFTMPVStream>)openToken:(NSString *)token NS_SWIFT_NAME(open(token:));
@end

/// Atomic sticky cancellation; cancel returns YES only for the first transition.
@interface WFTMPVCancelFlag : NSObject
@property(nonatomic, readonly) BOOL cancelled;
- (BOOL)cancel;
@end

@interface WFTMPVTrack : NSObject
@property(nonatomic, readonly, copy) NSString *identifier;
@property(nonatomic, readonly, copy) NSString *kind;
@property(nonatomic, readonly, copy) NSString *label;
@end

/// Immutable, copied values; no mpv event/node storage escapes its owning queue.
@interface WFTMPVSnapshot : NSObject
@property(nonatomic, readonly) uint64_t generation;
@property(nonatomic, readonly) uint64_t sequence;
@property(nonatomic, readonly) BOOL loaded;
@property(nonatomic, readonly) BOOL restarted;
@property(nonatomic, readonly) BOOL paused;
@property(nonatomic, readonly) BOOL buffering;
@property(nonatomic, readonly) BOOL ended;
@property(nonatomic, readonly) uint64_t positionMicroseconds;
@property(nonatomic, readonly, strong, nullable) NSNumber *durationMicroseconds;
@property(nonatomic, readonly) double rate;
@property(nonatomic, readonly) uint64_t renderedFrames;
@property(nonatomic, readonly) int failure;
@property(nonatomic, readonly) BOOL streamFailure;
@property(nonatomic, readonly, copy) NSString *container;
@property(nonatomic, readonly, copy, nullable) NSString *videoCodec;
@property(nonatomic, readonly, copy, nullable) NSString *audioCodec;
@property(nonatomic, readonly, copy) NSArray<WFTMPVTrack *> *tracks;
@property(nonatomic, readonly, copy, nullable) NSString *audioTrack;
@property(nonatomic, readonly, copy, nullable) NSString *subtitleTrack;
@end

@interface WFTMPVCloseReport : NSObject
@property(nonatomic, readonly) BOOL drained;
@property(nonatomic, readonly) BOOL terminated;
@property(nonatomic, readonly) int failure;
@property(nonatomic, readonly) uint64_t failureGeneration;
@property(nonatomic, readonly) BOOL streamFailure;
/// Fixed native cleanup steps, in execution order. Values are native error codes.
@property(nonatomic, readonly, copy) NSArray<NSNumber *> *errors;
@end

/// A dedicated test layer may correlate one acquisition with a pre-swap
/// sample of the current default framebuffer. All calls run on the render queue.
@protocol WFTMPVFrameProbe <NSObject>
- (void)beginFrame;
@property(nonatomic, readonly) BOOL acquiredDrawable;
- (void)sampleGeneration:(uint64_t)generation red:(uint8_t)red green:(uint8_t)green blue:(uint8_t)blue
    NS_SWIFT_NAME(sample(generation:red:green:blue:));
@end

/// One mpv core. Control/events and rendering use independent serial queues.
/// Completion/observation blocks run off MainActor and must only enqueue work.
@interface WFTMPVNative : NSObject
- (instancetype)initWithLayer:(CAMetalLayer *)layer
                     provider:(id<WFTMPVStreamProvider>)provider
                  observation:(void (^)(WFTMPVSnapshot *snapshot))observation
    NS_SWIFT_NAME(init(layer:provider:observation:));
- (void)startWithCompletion:(void (^)(int status))completion NS_SWIFT_NAME(start(completion:));
/// Stop only the matching load before releasing an invalidated stream read.
/// Runs on native control, never from a stream callback or with its lock held.
- (void)stopGeneration:(uint64_t)generation
            completion:(void (^)(int status))completion NS_SWIFT_NAME(stop(generation:completion:));
- (void)applyToken:(NSString *)token
        generation:(uint64_t)generation
          sequence:(uint64_t)sequence
           playing:(BOOL)playing
          position:(nullable NSNumber *)position
              rate:(double)rate
             audio:(nullable NSString *)audio
          subtitle:(nullable NSString *)subtitle
        completion:(void (^)(int status))completion
    NS_SWIFT_NAME(apply(token:generation:sequence:playing:position:rate:audio:subtitle:completion:));
- (void)setAudioMuted:(BOOL)muted
               volume:(double)volume
           completion:(void (^)(int status))completion
    NS_SWIFT_NAME(setAudio(muted:volume:completion:));
- (void)readAudioStateWithCompletion:(void (^)(BOOL muted, double volume))completion
    NS_SWIFT_NAME(readAudioState(completion:));
- (void)closeWithCompletion:(void (^)(WFTMPVCloseReport *report))completion NS_SWIFT_NAME(close(completion:));
@end

NS_ASSUME_NONNULL_END
