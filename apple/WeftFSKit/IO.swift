import Darwin
import FSKit
import Foundation
import WeftMountBridge

extension WeftVolume {
    func read(from item: FSItem, at offset: off_t, length: Int,
              into buffer: FSMutableFileDataBuffer) async throws -> FSReadFileResult {
        do {
            if Task.isCancelled { throw fsError(ECANCELED) }
            let lease = try callbacks.admitRead()
            defer { lease.finish() }
            guard offset >= 0, length >= 0, length <= buffer.length else { throw fsError(EINVAL) }
            let nativeID = try id(item)
            let pagingEpoch = try bridge.kernelPagingEpoch(nativeId: nativeID)
            var filled = 0
            repeat {
                if Task.isCancelled { throw fsError(ECANCELED) }
                let requested = min(length - filled, 256 * 1024)
                let (position, overflow) = UInt64(offset).addingReportingOverflow(UInt64(filled))
                guard !overflow, position <= UInt64(Int64.max) else { throw fsError(EOVERFLOW) }
                let result = try await bridge.readKernelItem(nativeId: nativeID, epoch: pagingEpoch, offset: position, length: UInt32(requested))
                let bytes = result.data
                let size = result.snapshot.attributes.size
                let available = size > position ? size - position : 0
                guard bytes.count <= requested, UInt64(bytes.count) <= available,
                      !bytes.isEmpty || available == 0 || requested == 0 else { throw fsError(EIO) }
                try buffer.withUnsafeMutableBytes { destination in
                    guard filled <= destination.count, bytes.count <= destination.count - filled else { throw fsError(EIO) }
                    bytes.withUnsafeBytes { source in
                        if !source.isEmpty {
                            UnsafeMutableRawBufferPointer(rebasing: destination[filled..<(filled + bytes.count)])
                                .copyMemory(from: source)
                        }
                    }
                }
                filled += bytes.count
                // `weft-file-cache` can return one verified block's remainder. A short RPC
                // block is not FSKit EOF: continue until the fixed reader's size
                // is reached or the entire supplied native buffer is filled.
                if filled == length || UInt64(bytes.count) == available {
                    return try required(FSReadFileResult(bytesRead: filled,
                                                          itemAttributes: items.attributes(result.snapshot)))
                }
            } while true
        } catch is CancellationError {
            throw fsError(ECANCELED)
        } catch {
            if Task.isCancelled { throw fsError(ECANCELED) }
            throw nativeError(error)
        }
    }

    func write(contents: Data, to item: FSItem, at offset: off_t) async throws -> FSWriteFileResult {
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            guard offset >= 0 else { throw fsError(EINVAL) }
            let (endOffset, overflow) = UInt64(offset).addingReportingOverflow(UInt64(contents.count))
            guard !overflow, endOffset <= UInt64(Int64.max) else { throw fsError(EOVERFLOW) }
            let nativeID = try id(item)
            if contents.isEmpty {
                let snapshot = try await bridge.getItem(nativeId: nativeID)
                return try required(FSWriteFileResult(bytesWritten: 0,
                    itemAttributes: items.attributes(snapshot), freeSpace: nil))
            }
            // FSKit expects the complete native buffer on a successful reply.
            // Await each bounded Rust write while retaining this callback lease;
            // a later failure is returned without disguising it as a short success.
            var written = 0
            repeat {
                let length = min(contents.count - written, 256 * 1024)
                let start = contents.index(contents.startIndex, offsetBy: written)
                let end = contents.index(start, offsetBy: length)
                let bytes = Data(contents[start..<end])
                let result = try await bridge.writeItem(nativeId: nativeID,
                    offset: UInt64(offset) + UInt64(written), data: bytes)
                guard result.written > 0, Int(result.written) <= bytes.count else { throw fsError(EIO) }
                written += Int(result.written)
                if written == contents.count {
                    return try required(FSWriteFileResult(bytesWritten: written,
                        itemAttributes: items.attributes(result.snapshot), freeSpace: nil))
                }
            } while true
        } catch { throw nativeError(error) }
    }

    var isDataCacheInhibited: Bool { false }

    func open(_ item: FSItem, modes: FSVolume.OpenModes, cacheMode: FSVolume.DataCacheMode,
              context: FSContext) async throws -> FSOpenItemResult {
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let weftItem = try native(item)
            if weftItem.kind == .directory {
                // Directory descriptors retain the native FSItem; they do not
                // open a file-content handle in the shared read/write pipeline.
                guard !modes.contains(.write) else { throw fsError(EISDIR) }
                return FSOpenItemResult(grantedCoherency: .noCache)
            }
            let mode: OpenMode = modes.contains(.write) ? .write : .read
            _ = try await bridge.openItem(nativeId: weftItem.nativeID, mode: mode)
            return FSOpenItemResult(grantedCoherency: .noCache)
        } catch { throw nativeError(error) }
    }

    func close(_ item: FSItem, context: FSContext) async {
        // Mapped page reads can still follow this descriptor close.
        // The SDK supplies no mode or FD; Rust closes this native item's owned
        // read/write handles on the non-failing cleanup lane and retains any failure.
        let lease = callbacks.admitClose()
        defer { lease.finish() }
        do {
            let nativeID = try id(item)
            let bridge = self.bridge
            try await Task { try await bridge.closeItem(nativeId: nativeID) }.value
        }
        catch { recordCloseFailure() }
    }

    func upgrade(_ item: FSItem, cacheMode: FSVolume.DataCacheMode,
                 context: FSContext) async throws -> FSUpgradeItemResult {
        FSUpgradeItemResult(grantedCoherency: .noCache)
    }

    var xattrOperationsInhibited: Bool { false }

    func xattr(named name: FSFileName, of item: FSItem, context: FSContext) async throws -> FSGetXattrResult {
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let bytes = try await bridge.getXattr(nativeId: id(item), name: nativeName(name))
            guard bytes.count <= 64 * 1024 else { throw fsError(EIO) }
            return try required(FSGetXattrResult(xattrValue: bytes))
        } catch { throw nativeError(error) }
    }

    func setXattr(named name: FSFileName, to value: Data?, on item: FSItem,
                  policy: FSVolume.SetXattrPolicy, context: FSContext) async throws -> FSSetXattrResult {
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let translated: XattrPolicy
            let bytes: Data
            switch policy {
            case .alwaysSet: translated = .upsert
            case .mustCreate: translated = .create
            case .mustReplace: translated = .replace
            case .delete: translated = .delete
            @unknown default: throw fsError(EINVAL)
            }
            if policy == .delete {
                bytes = Data()
            } else {
                bytes = try required(value)
                guard bytes.count <= 64 * 1024 else { throw fsError(E2BIG) }
            }
            _ = try await bridge.setXattr(nativeId: id(item), name: nativeName(name), value: bytes, policy: translated)
            return try required(FSSetXattrResult(freeSpace: nil))
        } catch { throw nativeError(error) }
    }

    func xattrs(of item: FSItem, context: FSContext) async throws -> FSListXattrsResult {
        do {
            let lease = try callbacks.admit()
            defer { lease.finish() }
            let names = try await bridge.listXattrs(nativeId: id(item))
            guard names.count <= 128 else { throw fsError(EIO) }
            return try required(FSListXattrsResult(xattrNames: names.map { FSFileName(string: $0) }))
        } catch { throw nativeError(error) }
    }
}
