## DPOpt: Differentially Private Query Optimization
### Secure implementations of operators obtained from SPECIAL: Synopsis Assisted Secure Collaborative Analytics

### Dependencies
1. emp-toolkit (v0.3.x)
https://github.com/emp-toolkit/emp-tool.git 
2. emp-ot (v0.3.x)
https://github.com/emp-toolkit/emp-ot.git 
3. emp-sh2pc (v0.3.x)
https://github.com/emp-toolkit/emp-sh2pc.git 

***If you choose to use the cmake commands below, please ensure the right version of the dependencies are cloned and installed in your same directory as DPOpt before building this project.

### Compilation
After you have installed dependencies, switch to the root directory of DPOpt and run the following in the specified order:

1. `cmake -S . -B local-build \
  -DCMAKE_PREFIX_PATH=$HOME/emp \
  -DCMAKE_FOLDER=$HOME/emp \
  -Demp-ot_DIR=$HOME/emp/cmake \
  -DCMAKE_INSTALL_PREFIX=$HOME/DPOpt-install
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
