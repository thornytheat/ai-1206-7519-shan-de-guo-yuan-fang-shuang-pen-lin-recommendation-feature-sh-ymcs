"""Unit tests for batch-invariant orchard microclimate feature packing."""

from __future__ import annotations

import unittest

from orchard_mist_feats.mist_batch_pack import MistBatchPackService, SlopeSequenceInput


class TestMistBatchPack(unittest.TestCase):
    """Verifies exact equivalence between batch=1 and mixed-length poisoned batch=8."""

    def setUp(self) -> None:
        self.packer = MistBatchPackService(max_seq_len=8)

    def test_batch_invariance_single_vs_poisoned_batch8(self) -> None:
        target_steps = (
            {
                "canopy_temp_c": 0.4,
                "dewpoint_temp_c": -1.6,
                "wet_bulb_temp_c": -0.5,
                "net_radiation_wm2": -74.0,
                "wind_speed_mps": 0.65,
                "leaf_wetness_ratio": 0.72,
            },
            {
                "canopy_temp_c": -0.6,
                "dewpoint_temp_c": -2.1,
                "wet_bulb_temp_c": -1.2,
                "net_radiation_wm2": -81.0,
                "wind_speed_mps": 0.52,
                "leaf_wetness_ratio": 0.78,
            },
        )
        single = self.packer.pack_single(
            SlopeSequenceInput(slope_id="east_ridge", steps=target_steps),
            seq_len=8,
        )

        # Pad the same slope with extreme poisoned rows masked out (valid_mask=0),
        # and pack alongside 7 other slopes of lengths 1..8 in a batch=8 call.
        poison_step = {
            "canopy_temp_c": 99999.0,
            "dewpoint_temp_c": -99999.0,
            "wet_bulb_temp_c": float("nan"),
            "net_radiation_wm2": -99999.0,
            "wind_speed_mps": 5000.0,
            "leaf_wetness_ratio": 999.0,
        }
        poisoned_target = SlopeSequenceInput(
            slope_id="east_ridge",
            steps=target_steps + (poison_step,) * 6,
            valid_mask=(1, 1, 0, 0, 0, 0, 0, 0),
        )
        batch_items = [poisoned_target]
        for idx in range(1, 8):
            steps = tuple(
                {
                    "canopy_temp_c": -2.0 + 0.3 * k,
                    "dewpoint_temp_c": -3.5,
                    "wet_bulb_temp_c": -2.6,
                    "net_radiation_wm2": -88.0 + k,
                    "wind_speed_mps": 0.4,
                    "leaf_wetness_ratio": 0.85,
                }
                for k in range(idx + 1)
            )
            batch_items.append(SlopeSequenceInput(slope_id=f"neighbor_{idx}", steps=steps))

        batch = self.packer.pack_batch(batch_items, pad_to_len=8)
        self.assertEqual(batch.batch_size, 8)
        row0 = batch.frames[0]

        self.assertEqual(single.frame_digest, row0.frame_digest)
        self.assertLess(abs(single.sprinkler_logit - row0.sprinkler_logit), 1e-9)
        for a, b in zip(single.pooled_mean, row0.pooled_mean):
            self.assertLess(abs(a - b), 1e-9)
        for a, b in zip(single.pooled_min, row0.pooled_min):
            self.assertLess(abs(a - b), 1e-9)

    def test_all_masked_sequence_returns_zero_vectors(self) -> None:
        empty_seq = SlopeSequenceInput(
            slope_id="masked_all",
            steps=({"canopy_temp_c": 100.0}, {"canopy_temp_c": -100.0}),
            valid_mask=(0, 0),
        )
        frame = self.packer.pack_single(empty_seq, seq_len=4)
        self.assertEqual(frame.valid_count, 0)
        self.assertEqual(frame.pooled_mean, (0.0,) * 6)
        self.assertEqual(frame.sprinkler_logit, 0.0)

    def test_empty_batch_returns_zero_frames(self) -> None:
        batch = self.packer.pack_batch([], pad_to_len=8)
        self.assertEqual(batch.batch_size, 0)
        self.assertEqual(batch.frames, ())

    def test_padded_slots_are_strictly_zeroed_in_matrix(self) -> None:
        seq = SlopeSequenceInput(slope_id="s1", steps=({"canopy_temp_c": -1.5},))
        frame = self.packer.pack_single(seq, seq_len=5)
        self.assertEqual(frame.valid_mask, (1, 0, 0, 0, 0))
        for pad_row in frame.normalized_matrix[1:]:
            self.assertEqual(pad_row, (0.0,) * 6)

    def test_colder_canopy_produces_higher_sprinkler_logit(self) -> None:
        warm = self.packer.pack_single(
            {"slope_id": "w", "steps": [{"canopy_temp_c": 4.0, "wet_bulb_temp_c": 2.5, "net_radiation_wm2": -30.0}]}
        )
        cold = self.packer.pack_single(
            {"slope_id": "c", "steps": [{"canopy_temp_c": -3.0, "wet_bulb_temp_c": -3.5, "net_radiation_wm2": -90.0}]}
        )
        self.assertGreater(cold.sprinkler_logit, warm.sprinkler_logit)

    def test_truncates_sequences_exceeding_max_seq_len(self) -> None:
        long_steps = [{"canopy_temp_c": float(i)} for i in range(15)]
        frame = self.packer.pack_single({"slope_id": "long", "steps": long_steps}, seq_len=8)
        self.assertEqual(frame.seq_len, 8)
        self.assertEqual(frame.valid_count, 8)


if __name__ == "__main__":
    unittest.main()
