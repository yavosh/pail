# KMS key rotation and data-key rewrapping

## Scope

Rotate the material of a customer-managed symmetric KMS key while keeping its key ID, ARN, and aliases.
Use the current material for new encryption. Keep earlier material available to decrypt existing ciphertext until key deletion.
Reuse `ReEncrypt` to wrap the same data key with current material or another KMS key. [AWS key rotation](https://docs.aws.amazon.com/kms/latest/developerguide/rotate-keys.html) · [AWS ReEncrypt](https://docs.aws.amazon.com/kms/latest/APIReference/API_ReEncrypt.html)

Applications keep the payload encrypted with its original data key when they rewrap that key.
Replacing a data key requires generating a new one and re-encrypting the application payload.

## 1. Store and select key material

- Add an append-only material history per KMS key. Store each generation's AES key and record the time and type of each rotation.
- Treat the legacy `material` field as generation zero. Migrate a key on its first rotation or rotation configuration change.
- Keep one persisted representation per key. Omit the legacy field on migration so an older pail rejects the new state during startup.
- Validate both representations at startup. Reject mixed representations, invalid material lengths, and invalid history or schedule fields.
- Derive the current generation from the last history entry. Retain the existing material ID calculation for generation zero.
- Keep ciphertext format v1 for generation zero. Add format v2 with the key ID and the material generation in its header.
- Authenticate the v2 header with the existing region, account, and encryption context. Resolve v1 blobs to generation zero.
- Resolve each ciphertext to a single generation before decryption. Reject unsupported formats, invalid generations, and authentication failures.
- Keep the engine mutex around material selection, rotation, and persistence. Copy history before appending to a state snapshot.
- Commit the history and schedule together through `CreatePrivateTemp`. Publish them in memory only after the commit succeeds.

## 2. Add on-demand rotation and history

- Add `RotateKeyOnDemand` and `ListKeyRotations` to the existing `TrentService` operation table.
- Accept key IDs and key ARNs. Use the AWS key state and error rules for each action.
- Complete on-demand rotation within the request. Return success after the new generation is durable.
- Allow 25 on-demand rotations per key. Preserve any existing automatic deadline.
- Return `ConflictException` within 20 minutes of a scheduled automatic rotation. [AWS RotateKeyOnDemand](https://docs.aws.amazon.com/kms/latest/APIReference/API_RotateKeyOnDemand.html)
- Implement `ROTATIONS_ONLY` and `ALL_KEY_MATERIAL`. Include generation zero only with `ALL_KEY_MATERIAL`.
- Return material IDs, current or noncurrent state, and completed rotation metadata. Match AWS response fields and pagination. [AWS ListKeyRotations](https://docs.aws.amazon.com/kms/latest/APIReference/API_ListKeyRotations.html) · [AWS rotation entry fields](https://docs.aws.amazon.com/kms/latest/APIReference/API_RotationsListEntry.html)
- Make `DescribeKey`, `Decrypt`, and data-key responses report the generation each operation actually used or describes.

## 3. Verify data-key rewrapping

- Generate a wrapped data key. Rotate its KMS key and call `ReEncrypt` with the same KMS key as the destination.
- Use the original generation and source context to open the input. Wrap the same bytes with current destination material and the destination context.
- Return the source and destination key ARNs and material IDs. Keep plaintext within the service during `ReEncrypt`.
- Verify that the old and new wrappers decrypt to the same bytes. Verify that those bytes still decrypt the original application payload.
- Cover another destination key and a changed encryption context. Document how clients can atomically replace the wrapped key in their own record.

## 4. Add automatic rotation

- Add `EnableKeyRotation`, `DisableKeyRotation`, and `GetKeyRotationStatus`. Default automatic rotation to off.
- Default the period to 365 days. Accept an explicit period of 90 to 2,560 days. [AWS EnableKeyRotation](https://docs.aws.amazon.com/kms/latest/APIReference/API_EnableKeyRotation.html)
- Persist the configured period and next deadline. Confirm repeated enable, period changes, and status field presence with an AWS recording.
- Process overdue rotations during locked KMS maintenance. Process deletions first and rotate only enabled keys with an active schedule.
- After missed deadlines, perform one rotation at the next eligible operation. Start the next period from that rotation.
- Suspend rotation while the key is disabled or pending deletion. Preserve the schedule and rotate an overdue key when it becomes enabled again.
- Match AWS status and error behavior for disabled keys, pending deletion, and deletion cancellation. Document pail's lazy timing and synchronous on-demand completion. [AWS key states](https://docs.aws.amazon.com/kms/latest/developerguide/key-state.html) · [AWS rotation status](https://docs.aws.amazon.com/kms/latest/APIReference/API_GetKeyRotationStatus.html)

## Acceptance checks

- Open a legacy state fixture. Decrypt v1 blobs before rotation, after multiple rotations, and after reopening the engine.
- Verify generation IDs, stable key IDs and aliases, rejection of invalid headers and contexts, and the 25-rotation boundary.
- Inject a failed state commit. Verify that the current material, history, and schedule still reflect the last successful commit.
- Exercise concurrent rotation, rewrapping, and decryption. Use fake time for deadlines, missed periods, and disabled or pending-deletion keys.
- Run the five rotation actions and the rewrap workflow through the AWS Go SDK and the real pail router.
- Add a differential scenario with bounded polling for AWS on-demand completion. Verify decrypted bytes and material ID relationships before masking them.
- Use an approved recording with dedicated test keys. Keep ciphertext and plaintext out of fixtures and schedule deletion only for keys created by the scenario.
- Update the README, KMS compatibility, limitations, storage guide, and agent guidance. Run the race suite, lint, and a pure-Go build.
