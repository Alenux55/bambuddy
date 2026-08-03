# Experimental P1/A1 chamber-camera fan-out

Bambuddy can share one physical port-6000 chamber-camera connection between
its web viewer, buffered snapshot consumers such as Obico, and native camera
clients connected through a virtual printer. Downstream slicer clients still
receive the native Bambu chamber-camera protocol over TLS; the stream is not
converted to MJPEG for them.

The feature is disabled by default. Enable **Experimental P1/A1 camera
fan-out** in the global Virtual Printer settings. Changing the setting
resynchronizes affected running virtual printers. Turning it off restores the
existing transparent TCP camera proxy.

## Scope

- Supported: P1, P1S, P1P, A1, and other models detected as port-6000
  chamber-image cameras.
- Not supported: RTSP/RTSPS camera models. Their port-322 transparent proxy is
  unchanged.
- The shared source is process-local. Running another Bambuddy instance or a
  client connected directly to the printer can still consume another physical
  camera slot.

Each consumer receives frames through a bounded queue. If a client cannot keep
up, Bambuddy drops its oldest queued frames so it cannot stall the physical
camera reader or other clients. The upstream connection remains available for
a short grace period after the final consumer disconnects to avoid reconnect
churn between snapshots and viewers.

## Verification

Capture connections from the Bambuddy host while opening a Bambuddy camera
viewer and Live View in two slicer clients:

```console
tcpdump -ni any host PRINTER_IP and tcp port 6000
```

There should be exactly one Bambuddy-to-printer TCP connection on port 6000.
The slicers should connect to the virtual printer address, authenticate with
that virtual printer's access code, and display the same live native stream.

If a slicer cannot connect, confirm that it trusts the shared Bambuddy virtual
printer CA certificate and that the virtual printer has a target printer with
a port-6000 chamber camera. Disable the experimental setting to compare against
the transparent proxy fallback.
