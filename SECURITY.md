# Security

musivum carries people's calls. If you find a way to listen in on or alter a call, join or
take over a room without a valid token, crash or exhaust the server from outside, or use its
TURN relay to reach what it should not reach, please report it privately so that it can be
fixed before it is known.

**How:** use "Report a vulnerability" under the Security tab of this repository on GitHub
(private vulnerability reporting). Say what you did, what happened and which commit or
version you tried it on; a client, script or packet capture that shows it is the best report.

**Code from elsewhere:** most of musivum is ported from LiveKit's server, and its WebRTC layer
comes from webrtc-rs. A flaw may therefore also be in the original. Report it here all the
same; if it is in LiveKit or webrtc-rs too, it is passed on to them privately, with your
consent, before anything is made public.

**What to expect:** an answer within a week. This is a small project without a security
team, so a fix may take longer than that, and you will be told what is being done. Reports
are credited in the fix unless you would rather not be named.

Only the latest commit on `main` is maintained; there are no supported older versions yet.
