#!/bin/sh
rclone move . garage:warc/ --include "*.warc.gz" --include "*.cdx" -P
