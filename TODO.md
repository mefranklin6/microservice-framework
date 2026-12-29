# TODO

## Drivers that must stay `DEVICE_CONCURRENCY=serial`

These drivers keep state shared by all devices without locking it, or with a protocol counter shared by all devices. In `parallel` mode, calls for different devices could corrupt that state. Until they're fixed, run them `serial` with more replicas.

| Driver | Shared state to fix |
|---|---|
| extron-sis | `deviceTypes` and `deviceModels` maps (no mutex). `keepAlivePollRoutines` is already guarded. |
| waveshare-modbus-poe-eth-relay | `modbusTransactionID` in `modbus.go`: one counter for every device, checked against each reply. It should be per connection. `relayCounts` is already guarded. |
| kramer-switcher | `recursions` counter shared by all devices, so one slow device uses up the retries of the others. |
| crestron-dm-switcher | `cmdPrompt`: one prompt string for every device; it should be per socketKey. |
| visca-ip | `sequenceNumber` (one counter for every camera) and the `autoTrackingLastUpdated` map (no mutex). |
| pjlink | Looks safe already: `connectionHashes` is guarded by `connectionHashesMutex`. It ran in `parallel` mode in the load test (2,000 fake projectors) without errors; switch it once you're satisfied. |
| sony-fpd | Looks safe already: the only package variable is the constant `apiKey`. Needs a parallel load test, then it can switch. |

To fix one:

1. Open a pull request to Dartmouth-OpenAV for the driver.
2. Until it's merged, carry the fix as a patch in `openav-builds`, applied before the build.
3. Run the parallel load test against it.
4. Switch it to `parallel` in `deploy/drivers.yml` and lower its replica count.

## High priority: UDP drivers can't serve more than one device per container

attero-tech-bt and visca-ip use UDP. For every device, the framework opens a listener on the same local port (`DefaultSocketPort`, in `establishSocketConnectionIfNeeded`), so the second device fails with "address already in use". Until this is fixed, those containers can serve only one device each.

This is in the framework, not the drivers, so it can be fixed in this repository: one shared listener per local port, handing each reply to the device it came from by remote address.
