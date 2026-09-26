#import <Foundation/Foundation.h>

NS_ASSUME_NONNULL_BEGIN

/// Keeps the immutable bytesNoCopy owner in Objective-C. Swift Data can inline
/// a short value and release that owner early. No decoded pixels or business
/// state cross this bounded copy adapter.
@interface WFTVideoBytes : NSObject
- (instancetype)init NS_UNAVAILABLE;
+ (instancetype)new NS_UNAVAILABLE;
@property(nonatomic, readonly) NSUInteger count;
- (instancetype)initWithBytesNoCopy:(void *)bytes
                             count:(NSUInteger)count
                       deallocator:(void (^)(void *bytes, NSUInteger count))deallocator
    NS_SWIFT_NAME(init(bytesNoCopy:count:deallocator:));
/// Synchronous bounded copy; the destination must be writable for capacity bytes.
/// The pointer is never retained and the immutable NSData owner stays alive.
- (BOOL)copyTo:(void *)destination capacity:(NSUInteger)capacity count:(NSUInteger)count
    NS_SWIFT_NAME(copy(to:capacity:count:));
@end

NS_ASSUME_NONNULL_END
