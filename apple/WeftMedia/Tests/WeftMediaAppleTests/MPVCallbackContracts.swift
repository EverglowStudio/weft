import Foundation
import QuartzCore
@preconcurrency import WeftMediaMPV
@preconcurrency import XCTest
@testable import WeftMediaApple

private final class CallbackStreamProvider: NSObject, WFTMPVStreamProvider, @unchecked Sendable {
    nonisolated func open(token: String) -> (any WFTMPVStream)? {
        XCTFail("The callback contract must not open a stream")
        return nil
    }
}

@MainActor
final class MPVCallbackContracts: XCTestCase {
    func testObservationFromBackgroundUsesMailboxAndEnqueuesMainActor() async {
        let mailbox = MPVObservationMailbox()
        // Registration is deliberately performed on MainActor, as in the owner
        // whose inferred actor-isolated observation block caused the real trap.
        let callback = MPVNativeCallbacks.observation(to: mailbox)
        let returned = expectation(description: "Native background callback returned")
        let delivered = expectation(description: "MainActor consumed the mailbox")
        mailbox.wake = { @Sendable in
            Task { @MainActor in
                XCTAssertTrue(Thread.isMainThread)
                XCTAssertNotNil(mailbox.take())
                XCTAssertNil(mailbox.take())
                delivered.fulfill()
            }
        }
        DispatchQueue(label: "weft.mpv.contract.observation").async {
            XCTAssertFalse(Thread.isMainThread)
            // Only object ownership is exercised; no media fields are fabricated
            // or interpreted as Opened. ObjC allocates the immutable envelope.
            callback(WFTMPVSnapshot())
            returned.fulfill()
        }
        let result = await XCTWaiter.fulfillment(of: [returned, delivered], timeout: 5)
        XCTAssertEqual(result, .completed)
        mailbox.close()
        // Also release a pending slot if the delivery assertion timed out.
        while mailbox.take() != nil {}
        await mailbox.join()
    }

    func testStartApplyAndCloseReplyFromActualNativeControlQueue() async {
        let mailbox = MPVObservationMailbox()
        let native = WFTMPVNative(layer: CAMetalLayer(), provider: CallbackStreamProvider(),
                                 observation: MPVNativeCallbacks.observation(to: mailbox))
        // The uninitialized/closed guards invoke the actual ObjC completion
        // blocks on weft.mpv.control without a media input or GL initialization.
        let applied: Int32 = await withCheckedContinuation { continuation in
            let callback = MPVNativeCallbacks.status(resuming: continuation)
            native.apply(token: "weft-media://callback-contract", generation: 1, sequence: 1,
                         playing: false, position: nil, rate: 1, audio: nil, subtitle: nil) { @Sendable status in
                XCTAssertFalse(Thread.isMainThread)
                callback(status)
            }
        }
        XCTAssertTrue(Thread.isMainThread)
        XCTAssertEqual(applied, -4) // MPV_ERROR_INVALID_PARAMETER

        let closed: MPVNativeCallbacks.CloseValue = await withCheckedContinuation { continuation in
            let callback = MPVNativeCallbacks.close(resuming: continuation)
            native.close { @Sendable report in
                XCTAssertFalse(Thread.isMainThread)
                callback(report)
            }
        }
        XCTAssertTrue(Thread.isMainThread)
        XCTAssertTrue(closed.drained)
        XCTAssertTrue(closed.terminated)
        XCTAssertEqual(closed.failure, 0)
        XCTAssertEqual(closed.failureGeneration, 0)
        XCTAssertFalse(closed.streamFailure)
        XCTAssertTrue(closed.errors.isEmpty)

        let started: Int32 = await withCheckedContinuation { continuation in
            let callback = MPVNativeCallbacks.status(resuming: continuation)
            native.start { @Sendable status in
                XCTAssertFalse(Thread.isMainThread)
                callback(status)
            }
        }
        XCTAssertTrue(Thread.isMainThread)
        XCTAssertEqual(started, -4) // A closed owner must not initialize mpv.
        mailbox.close()
        await mailbox.join()
    }
}
