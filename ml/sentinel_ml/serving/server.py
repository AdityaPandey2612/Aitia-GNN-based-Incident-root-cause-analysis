"""CPU gRPC server for RankRootCauses (phase 2 skeleton).

Generate stubs first:

    python -m grpc_tools.protoc -I ../proto --python_out=sentinel_ml/serving/gen \
        --grpc_python_out=sentinel_ml/serving/gen ../proto/sentinel/v1/ranker.proto

Then implement `RootCauseRankerServicer.RankRootCauses`:
  1. validate_request(...)  -> REJECTED on ValidationError
  2. tensors from row-major values/masks (zero-fill masked values)
  3. TDGAT forward under torch.inference_mode(); temperature-calibrated softmax
  4. ABSTAINED if top probability < acceptance threshold or coverage too low
  5. return candidates sorted by score with model_version
"""

from __future__ import annotations

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Sentinel model server")
    parser.add_argument("--addr", default="127.0.0.1:50051")
    parser.add_argument("--checkpoint", help="trained TDGAT state_dict")
    args = parser.parse_args()
    raise SystemExit(
        f"gRPC stubs not generated yet; see module docstring (would serve on {args.addr})"
    )


if __name__ == "__main__":
    main()
