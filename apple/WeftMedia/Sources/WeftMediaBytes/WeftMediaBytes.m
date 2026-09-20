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

- (NSData *)prefix:(NSUInteger)maximumCount {
    return [_data subdataWithRange:NSMakeRange(0, MIN(maximumCount, _data.length))];
}

- (void)respondTo:(AVAssetResourceLoadingDataRequest *)request {
    [request respondWithData:_data];
}

@end
