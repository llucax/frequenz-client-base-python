# Frequenz Client Base Library Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- `BaseApiClient.disconnect()` no longer calls `__aexit__()`. If your client overrides `__aexit__()` to clean up resources, move that cleanup to `disconnect()` and await `super().disconnect()`. The cleanup will then run on explicit disconnect and when leaving an `async with` block. Keep logic that needs the block's exception in `__aexit__()`.
- `BaseApiClient.connect()` raises `RuntimeError` if the client is already connected and the requested URL, API key, or signing secret would change. To apply new settings, await `client.disconnect()` before calling `client.connect()` with the new settings. Calling `connect()` again with the same settings still does nothing.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->
