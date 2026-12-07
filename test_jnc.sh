#!/bin/bash

OUTPUT_FILE="results.txt"
> "$OUTPUT_FILE"

for i in {1..1000}; do
    ./bin/test_joint_noise_clipped 1 12345 &
    ./bin/test_joint_noise_clipped 2 12345 >> "$OUTPUT_FILE"
    wait
done

echo "Completed 100 runs. Results saved to $OUTPUT_FILE"