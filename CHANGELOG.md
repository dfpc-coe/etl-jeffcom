# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v1.23.0 - 2026-12-25

- :bug: Compare the webhook `APIKey` in constant time and reject every request while it is empty
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v1.22.0

- :arrow_up: Update Core Dependencies

### v1.21.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v1.20.0

- :arrow_up: Update Core Dependencies

### v1.19.0

- :arrow_up: Update Core Dependencies

### v1.18.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v1.17.0

- :arrow_up: Update Core Dependencies

### v1.16.2

- :arrow_up: Update Core Dependencies

### v1.16.1

- :arrow_up: Update Core Dependencies

### v1.16.0

- :arrow_up: Update Core Dependencies

### v1.15.0

- :rocket: Update Core Dependencies

### v1.14.2

- :bug: pre-parse stale time

### v1.14.1

- :bug: Caclculate stale from receipt time

### v1.14.0

- :bug: Explicitly set start/stale values

### v1.13.0

- :bug: Explicitly set archived = false

### v1.12.2

- :rocket: Update Metadata Location

### v1.12.1

- :rocket: Don't archive resubmitted features

### v1.12.0

- :rocket: Add additional optional fields

### v1.11.0

- :rocket: Add ability to rebroadcast data from ConnectionFeature store

### v1.10.0

- :rocket: Fix metadata location

### v1.9.0

- :rocket: Wire up submission

### v1.8.2

- :rocket: Strong validation of the API Key

### v1.8.1

- :rocket: Update Dependencies

### v1.8.0

- :rocket: Move to webhook approach

### v1.7.1

- :rocket: Allow Null Unit Values

### v1.7.0

- :rocket: Procedural Requests

### v1.6.0

- :rocket: Add Output Schema Support

### v1.5.0

- :tada: Introduce Unit Support

### v1.4.0

- :bug: Correct Coordinates

### v1.3.1

- :bug: TS Updates

### v1.3.0

- :bug: Schema Updates

### v1.2.0

- :rocket: Upstream API Fixes have been implemented

### v1.1.0

- :rocket: Add Incidents Data

### v1.0.1

- :rocket: Add API Token Collection

### v1.0.0

- :rocket: Initial Approach
