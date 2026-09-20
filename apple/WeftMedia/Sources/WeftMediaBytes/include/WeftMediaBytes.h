#import <AVFoundation/AVFoundation.h>
#import <Foundation/Foundation.h>

NS_ASSUME_NONNULL_BEGIN

/// Keeps NSData on the Objective-C side of respondWithData:. Swift Data can
/// inline a short value and release its bytesNoCopy owner before AVFoundation
/// receives it. No decoded pixels or business state cross this adapter.
@interface WFTVideoBytes : NSObject
- (instancetype)init NS_UNAVAILABLE;
+ (instancetype)new NS_UNAVAILABLE;
@property(nonatomic, readonly) NSUInteger count;
- (instancetype)initWithBytesNoCopy:(void *)bytes
                             count:(NSUInteger)count
                       deallocator:(void (^)(void *bytes, NSUInteger count))deallocator
    NS_SWIFT_NAME(init(bytesNoCopy:count:deallocator:));
- (NSData *)prefix:(NSUInteger)maximumCount;
- (void)respondTo:(AVAssetResourceLoadingDataRequest *)request NS_SWIFT_NAME(respond(to:));
@end

NS_ASSUME_NONNULL_END
