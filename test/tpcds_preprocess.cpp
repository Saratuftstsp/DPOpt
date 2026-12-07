#include "tpcds_preproc.hpp"

int main(int argc, char** argv){
    /*if(argc < 2){
        std::cerr << "Usage: " << argv[0] << " <num_rows>\n";
        return 1;
    }

    int num_rows_to_preprocess = atoi(argv[1]);*/

    int num_rows_to_preprocess = 12;
    std::vector<std::string> table_names = {"store"};
    std::string qname = "tpcds_q1";
    std::vector<std::vector<int>> relevant_columns_idxs = {{0,5}};
    PreProc preprocessor(num_rows_to_preprocess, table_names, qname, relevant_columns_idxs);
    preprocessor.create_public_mapping_and_domains();
}

