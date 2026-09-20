import Darwin
import Foundation
import Network
import dnssd

/// System facts only. The host forwards these to the Rust RouteSession; it does
/// not parse workspace/node TXT entries, choose routes, or create HTTP clients.
public struct PeerDiscoveryEvent: Sendable {
  public enum Kind: Sendable {
    case resolved(serviceID: String, hostname: String, port: UInt16, txt: Data)
    case removed(serviceID: String)
    case networkChanged
    case failed
  }
  public let generation: UInt64
  public let sequence: UInt64
  public let kind: Kind
}

public enum PeerDiscoveryFailure: Error, Sendable {
  case invalidInput
  case capacity
  case system
  case backpressure
}

/// DNSServiceResolve exports the existing Rust listener's SRV hostname and port.
/// No second listener, NWConnection, or application transport is created here.
@MainActor
public final class PeerDiscoveryBridge {
  public static let serviceType = "_weft-peer._tcp"
  private static let maximumServices = 32
  private static let maximumTXTBytes = 1024

  private let sink: (PeerDiscoveryEvent) -> Bool
  private let onFailure: (PeerDiscoveryFailure) -> Void
  private let generation: UInt64
  private var sequence: UInt64 = 0
  private var browser: DNSServiceRef?
  private var monitor: NWPathMonitor?
  private var resolutions: [String: Resolution] = [:]
  private var stopped = false

  /// Obtain generation from Rust begin_discovery before creating a new bridge.
  /// The sink must submit synchronously to Rust's bounded queue. Returning
  /// false stops discovery and reports backpressure instead of buffering events.
  public init(
    generation: UInt64,
    sink: @escaping (PeerDiscoveryEvent) -> Bool,
    onFailure: @escaping (PeerDiscoveryFailure) -> Void
  ) throws {
    guard generation > 0 else { throw PeerDiscoveryFailure.invalidInput }
    self.generation = generation
    self.sink = sink
    self.onFailure = onFailure
  }

  public func start() throws {
    guard browser == nil, !stopped else { throw PeerDiscoveryFailure.invalidInput }
    let result = DNSServiceBrowse(
      &browser, 0, 0, Self.serviceType, "local.",
      { _, flags, interface, error, name, type, domain, context in
        guard let context else { return }
        MainActor.assumeIsolated {
          let bridge = Unmanaged<PeerDiscoveryBridge>.fromOpaque(context).takeUnretainedValue()
          bridge.browsed(
            flags: flags, interface: interface, error: error,
            name: name, type: type, domain: domain)
        }
      }, Unmanaged.passUnretained(self).toOpaque()
    )
    guard result == kDNSServiceErr_NoError, let browser else {
      stop()
      throw PeerDiscoveryFailure.system
    }
    guard DNSServiceSetDispatchQueue(browser, .main) == kDNSServiceErr_NoError else {
      stop()
      throw PeerDiscoveryFailure.system
    }
    let monitor = NWPathMonitor()
    monitor.pathUpdateHandler = { [weak self] _ in
      MainActor.assumeIsolated { self?.emit(.networkChanged) }
    }
    self.monitor = monitor
    monitor.start(queue: .main)
  }

  /// Run on the same serial queue as every DNS-SD callback. Deallocation
  /// synchronously cancels callbacks before their contexts are released.
  public func stop() {
    stopped = true
    monitor?.cancel()
    monitor = nil
    if let browser { DNSServiceRefDeallocate(browser) }
    browser = nil
    for resolution in resolutions.values { resolution.stop() }
    resolutions.removeAll()
  }

  private func browsed(
    flags: DNSServiceFlags, interface: UInt32, error: DNSServiceErrorType,
    name: UnsafePointer<CChar>?, type: UnsafePointer<CChar>?, domain: UnsafePointer<CChar>?
  ) {
    guard !stopped else { return }
    guard error == kDNSServiceErr_NoError,
      let name = boundedString(name, maximum: 63),
      let type = boundedString(type, maximum: 64),
      let domain = boundedString(domain, maximum: 253)
    else {
      fail(.system)
      return
    }
    let key = "\(interface)|\(name.utf8.count):\(name)|\(type)|\(domain)"
    guard key.utf8.count <= 512 else {
      fail(.capacity)
      return
    }
    if flags & UInt32(kDNSServiceFlagsAdd) == 0 {
      resolutions.removeValue(forKey: key)?.stop()
      emit(.removed(serviceID: key))
      return
    }
    guard resolutions[key] == nil else { return }
    guard resolutions.count < Self.maximumServices else {
      fail(.capacity)
      return
    }
    let resolution = Resolution(bridge: self, key: key)
    resolutions[key] = resolution
    let result = DNSServiceResolve(
      &resolution.reference, 0, interface, name, type, domain,
      { _, _, _, error, _, hostname, port, length, txt, context in
        guard let context else { return }
        MainActor.assumeIsolated {
          let resolution = Unmanaged<Resolution>.fromOpaque(context).takeUnretainedValue()
          resolution.bridge?.resolved(
            resolution, error: error,
            hostname: hostname, port: port, length: length, txt: txt)
        }
      }, Unmanaged.passUnretained(resolution).toOpaque()
    )
    guard result == kDNSServiceErr_NoError, let reference = resolution.reference,
      DNSServiceSetDispatchQueue(reference, .main) == kDNSServiceErr_NoError
    else {
      resolutions.removeValue(forKey: key)?.stop()
      emit(.failed)
      return
    }
    // Keep the bounded resolver while this browse result exists. DNS-SD
    // reports SRV/TXT updates itself; this is not an application retry loop.
  }

  private func resolved(
    _ resolution: Resolution, error: DNSServiceErrorType,
    hostname: UnsafePointer<CChar>?, port: UInt16, length: UInt16,
    txt: UnsafePointer<UInt8>?
  ) {
    guard !stopped, resolutions[resolution.key] === resolution else { return }
    guard error == kDNSServiceErr_NoError,
      let hostname = boundedString(hostname, maximum: 254),
      length > 0, Int(length) <= Self.maximumTXTBytes, let txt
    else {
      resolutions.removeValue(forKey: resolution.key)?.stop()
      emit(.failed)
      return
    }
    emit(
      .resolved(
        serviceID: resolution.key, hostname: hostname,
        port: UInt16(bigEndian: port), txt: Data(bytes: txt, count: Int(length))))
  }

  private func emit(_ kind: PeerDiscoveryEvent.Kind) {
    guard !stopped else { return }
    guard sequence < UInt64.max else {
      fail(.capacity)
      return
    }
    sequence += 1
    if !sink(PeerDiscoveryEvent(generation: generation, sequence: sequence, kind: kind)) {
      fail(.backpressure)
    }
  }

  private func fail(_ error: PeerDiscoveryFailure) {
    guard !stopped else { return }
    stop()
    onFailure(error)
  }

  isolated deinit { stop() }

  @MainActor
  private final class Resolution {
    weak var bridge: PeerDiscoveryBridge?
    let key: String
    var reference: DNSServiceRef?

    init(bridge: PeerDiscoveryBridge, key: String) {
      self.bridge = bridge
      self.key = key
    }
    func stop() {
      if let reference { DNSServiceRefDeallocate(reference) }
      reference = nil
    }
  }
}

/// Publish the Rust PeerService's TXT bytes and its already-listening TCP port.
/// The same PeerService incarnation must be registered on that authenticated port.
@MainActor
public final class PeerServicePublisher {
  private var reference: DNSServiceRef?
  private let onFailure: (PeerDiscoveryFailure) -> Void

  public init(port: UInt16, txt: Data, onFailure: @escaping (PeerDiscoveryFailure) -> Void) throws {
    self.onFailure = onFailure
    guard port > 0, !txt.isEmpty, txt.count <= 1024 else { throw PeerDiscoveryFailure.invalidInput }
    let result = txt.withUnsafeBytes { bytes in
      DNSServiceRegister(
        &reference, 0, 0, nil, PeerDiscoveryBridge.serviceType,
        "local.", nil, port.bigEndian, UInt16(txt.count), bytes.baseAddress,
        { _, _, error, _, _, _, context in
          guard error != kDNSServiceErr_NoError, let context else { return }
          MainActor.assumeIsolated {
            let publisher = Unmanaged<PeerServicePublisher>.fromOpaque(context)
              .takeUnretainedValue()
            publisher.stop()
            publisher.onFailure(.system)
          }
        }, Unmanaged.passUnretained(self).toOpaque())
    }
    guard result == kDNSServiceErr_NoError, let reference,
      DNSServiceSetDispatchQueue(reference, .main) == kDNSServiceErr_NoError
    else {
      stop()
      throw PeerDiscoveryFailure.system
    }
  }

  public func stop() {
    if let reference { DNSServiceRefDeallocate(reference) }
    reference = nil
  }

  isolated deinit { stop() }
}

private func boundedString(_ pointer: UnsafePointer<CChar>?, maximum: Int) -> String? {
  guard let pointer else { return nil }
  let length = strnlen(pointer, maximum + 1)
  guard length > 0, length <= maximum else { return nil }
  return String(bytes: UnsafeRawBufferPointer(start: pointer, count: length), encoding: .utf8)
}
