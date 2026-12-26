# liberika source pin

This directory contains the player, FFmpeg bindings and plugin types from
[liberika 0.3.9](https://github.com/AimesSoft/liberika/tree/422de908b97eb47fb17789f3671fde4742c27c31),
revision `422de908b97eb47fb17789f3671fde4742c27c31`. The upstream source is
covered by [MPL 2.0](LICENSE). Keep the [third-party notices](packaging/THIRD_PARTY_NOTICES.md),
the embedded [font notice](crates/erika/assets/NOTICE.md) and its
[Apache 2.0 license](packaging/LICENSE.Apache-2.0) with redistributions.

The workspace includes the three runtime crates and their source assets.
Upstream applications, example programs, test recordings and tests that
embed the recording are omitted. Local changes include a controlled reader,
interruptible source registration, controlled subtitle access, timestamp
correction for transport streams, display headroom and surround layout
selection. XML identifiers use format terminology. The build scripts use
system FFmpeg for macOS and select verified target-specific libraries for
mobile, TV and Catalyst builds.

The native build tool is maintained in [apple/Liberika](../../apple/Liberika/README.md).
When updating the pin, review the upstream changes against this import,
reapply the local modifications in source control, update the native source
revision and hashes, and run the decoder, display and Apple binding checks.
