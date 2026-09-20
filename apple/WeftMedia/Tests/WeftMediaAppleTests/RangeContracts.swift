import XCTest
@testable import WeftMediaApple

@MainActor
final class RangeContracts: XCTestCase {
    func testAVFoundationAllDataRequestIgnoresRequestedLength() throws {
        XCTAssertEqual(try VideoResourceLoader.endOffset(offset: 17, length: 1, toEnd: true, size: 9_000_000), 9_000_000)
    }

    func testFiniteRequestsClampOnlyAtPinnedEOF() throws {
        XCTAssertEqual(try VideoResourceLoader.endOffset(offset: 98, length: 8, toEnd: false, size: 100), 100)
        XCTAssertEqual(try VideoResourceLoader.endOffset(offset: 100, length: 0, toEnd: false, size: 100), 100)
        XCTAssertThrowsError(try VideoResourceLoader.endOffset(offset: 101, length: 1, toEnd: false, size: 100))
        XCTAssertThrowsError(try VideoResourceLoader.endOffset(offset: -1, length: 1, toEnd: false, size: 100))
        XCTAssertThrowsError(try VideoResourceLoader.endOffset(offset: 0, length: -1, toEnd: false, size: 100))
        XCTAssertThrowsError(try VideoResourceLoader.endOffset(offset: 0, length: 1, toEnd: true, size: UInt64.max))
    }

    func testContainerObservationUsesBytesNotFilename() {
        XCTAssertEqual(VideoMetadata.container(Data([0, 0, 0, 24] + Array("ftypisom".utf8))), "ISO BMFF")
        XCTAssertEqual(VideoMetadata.container(Data([0x1a, 0x45, 0xdf, 0xa3])), "EBML (Matroska/WebM)")
        XCTAssertEqual(VideoMetadata.container(Data("not a movie".utf8)), "unknown")
    }
}
