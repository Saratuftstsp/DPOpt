## DPOpt: Differentially Private Query Optimization
### System Overview
DPOpt is a privacy-aware encrypted database query engine that optimizes queries using differentially private statistics. The garbled circuits model of multi-party secure computation is used to run queries over the union of data from multiple distrustful data-owners. A joint noise protocol is used to compute differentially private statistics. Additive secret shares are used to send data to the servers.
<p align="center">
  <img src="./system_design.png" alt="System Design Diagram" width="700">
</p>


Main contributions:
1. Oblivious Counting to construct histograms over secret-shared data from multiple parties.
2. Joint Noise Protocol that adds one-sided discrete Laplace noise to histogram counts.
3. Statistics Monitor that adjusts stale statistics to ensure query responses are accurate.

Secure implementations of operators obtained from SPECIAL: Synopsis Assisted Secure Collaborative Analytics

### Dependencies
1. emp-toolkit (v0.3.x)
https://github.com/emp-toolkit/emp-tool.git 
2. emp-ot (v0.3.x)
https://github.com/emp-toolkit/emp-ot.git 
3. emp-sh2pc (v0.3.x)
https://github.com/emp-toolkit/emp-sh2pc.git 

***If you choose to use the cmake commands below, please ensure the right version of the dependencies are cloned and installed in the same directory as DPOpt before building this project.

### Compilation
The given commands assume the dependencies are installed in the parent directory of DPOpt, under the subdirectory called "emp". Please change the commands accordingly if you install the dependencies elsewhere.
After you have installed dependencies, switch to the root directory of DPOpt and run the following in the specified order:

1. `cmake -S . -B build-server \
  -DCMAKE_PREFIX_PATH="$(pwd)/emp" \
  -DCMAKE_FOLDER="$(pwd)/emp" \
  -Demp-ot_DIR="$(pwd)/emp/cmake" \
  -DCMAKE_INSTALL_PREFIX="$(pwd)"
`

2. `cmake --build local-build -j2`
3. `cd ~/DPOpt/local-build`
4. `make -j2`


### Test

* Examples: test Query 1 from selected TPC-DS workload (2 filters, 2 joins), type
	`./bin/test_tpcds_q1  1 12345 & ./bin/test_tpcds_q1 2 12345`

* Test differentially private query optimizer and executor
   `./bin/test_qplan 1 12345 & ./bin/test_qplan 2 12345`

	
### Question
Please send email to sara.alam@tufts.edu
