# MediaSoup AV1 L1T3 SFU Server

A Selective Forwarding Unit (SFU) server implementation using MediaSoup with AV1 scalable video coding (L1T3 mode). This setup allows one broadcaster to stream video while multiple receivers get different quality layers based on SFU decisions.

## Features

- **AV1 Codec Support**: Uses AV1 video codec with L1T3 scalability mode
- **Scalable Video Coding**: 1 spatial layer, 3 temporal layers (L1T3)
- **Adaptive Layer Selection**: SFU automatically selects optimal layer per receiver
- **Real-time Statistics**: Monitor bitrate, packets, and layer information
- **Web-based Interface**: HTML5 clients for broadcaster and receivers

## Architecture