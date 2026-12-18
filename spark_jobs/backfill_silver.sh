#!/bin/bash
for y in 2022 2023 2024; do for m in $(seq 1 12); do
  [ "$y-$m" = "2023-1" ] && continue
  make silver Y=$y M=$m 2>&1 | grep -E "RESULT|Exception|Error"
done; done
echo DONE
