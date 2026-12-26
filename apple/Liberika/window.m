#import <AppKit/AppKit.h>
#import <QuartzCore/CAMetalLayer.h>
#import <QuartzCore/CATransaction.h>

// Test-only AppKit host. All calls are on the application's original main thread.
static NSWindow *window;

void weft_test_show(uint64_t retainedLayer) {
    @autoreleasepool {
        [NSApplication sharedApplication];
        [NSApp setActivationPolicy:NSApplicationActivationPolicyAccessory];
        [NSApp finishLaunching];
        window = [[NSWindow alloc] initWithContentRect:NSMakeRect(40, 60, 640, 360)
            styleMask:NSWindowStyleMaskTitled backing:NSBackingStoreBuffered defer:NO];
        window.releasedWhenClosed = NO;
        window.title = @"Trove · Playback verification";
        CAMetalLayer *layer = (__bridge_transfer CAMetalLayer *)(void *)(uintptr_t)retainedLayer;
        window.contentView.wantsLayer = YES;
        window.contentView.layer = layer;
        [window orderFront:nil];
    }
}

void weft_test_tick(void) {
    @autoreleasepool {
        NSDate *end = [NSDate dateWithTimeIntervalSinceNow:1.0 / 60.0];
        do {
            NSEvent *event = [NSApp nextEventMatchingMask:NSEventMaskAny untilDate:end
                inMode:NSDefaultRunLoopMode dequeue:YES];
            if (event) [NSApp sendEvent:event];
            else break;
        } while ([end timeIntervalSinceNow] > 0);
        [NSApp updateWindows];
        [CATransaction flush];
    }
}

void weft_test_hide(void) {
    @autoreleasepool {
        [window orderOut:nil];
        [window close];
        window = nil;
    }
}
