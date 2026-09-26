#import "WeftMediaBytes.h"

@implementation WFTVideoBytes {
    NSData *_data;
}

- (instancetype)initWithBytesNoCopy:(void *)bytes
                             count:(NSUInteger)count
                       deallocator:(void (^)(void *, NSUInteger))deallocator {
    self = [super init];
    if (self) {
        _data = [[NSData alloc] initWithBytesNoCopy:bytes length:count deallocator:deallocator];
    }
    return self;
}

- (NSUInteger)count { return _data.length; }

- (BOOL)copyTo:(void *)destination capacity:(NSUInteger)capacity count:(NSUInteger)count {
    if (!destination || count == 0 || count > 256 * 1024 || count > capacity || count > _data.length) {
        return NO;
    }
    [_data getBytes:destination length:count];
    return YES;
}

@end
