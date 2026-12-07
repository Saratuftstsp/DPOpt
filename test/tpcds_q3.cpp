#include "emp-sh2pc/emp-sh2pc.h"
#include "core/relation.hpp"
#include "core/op_filter.hpp"
#include "core/op_filter_syscat.hpp"
#include "core/op_agg_count.hpp"
#include <iostream>
#include <string>
#include <chrono>

#include "core/op_equijoin_syscat.hpp"
#include "core/op_equijoin.hpp"
#include "core/op_idx_equijoin.hpp"  // Including the new header file
#include <map>
#include "core/op_scanner_ss.hpp"
#include "core/global_string_encoder.hpp"
#include <tuple>
#include <sys/resource.h>

using namespace emp;

//#define NUM_OF_ROWS 2
#define NUM_TABLES 5
#define STRING_MAPPING_FILENAME "tpcds_q1_string_mapping.csv"

long getPeakMemoryBytes() {
    struct rusage usage;
    getrusage(RUSAGE_SELF, &usage);
    // Note: ru_maxrss is in kilobytes on Linux, and bytes on macOS
    return usage.ru_maxrss; 
}

void get_relations(int party, std::vector<int> num_cols, std::vector<int> num_rows, 
    std::map<string, SecureRelation*> &rels_dict, GlobalStringEncoder &encoder, 
    std::map<string,std::vector<int>> &schema_dict){
    std::vector<std::string> tpcds_tables = {
    "store_sales", "catalog_sales", "web_sales", "item", "inventory"
    };  
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < NUM_TABLES; i++){
        relname = tpcds_tables[i];
        std::string fname = party==BOB ? "./tpcds/secret_shares/" +relname +"_bob.dat": "./tpcds/secret_shares/" + relname +"_alice.dat";  
        ScanSSOperator s = ScanSSOperator(fname, num_cols[i], num_rows[i], encoder);
        s.delimiter = '|';
        s.execute(*rels_dict[relname], party); // get histogram also, non-emp
        schema_dict[relname] = rels_dict[relname]->col_types;
        //rels_dict[relname]->print_relation("Testing Scanner: \n");
        
    }
   
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_scan = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    std::cout << "Time taken to scan relations: " << duration_scan << " ms" << std::endl;
}

void load_domains(std::map<std::string, std::vector<Stats>>& rel_stats_dict,const std::vector<std::string>& tpcds_tables, std::vector<int> relevant_columns_idxs){

    for (const std::string& relname : tpcds_tables) {

        std::vector<Stats> rel_stats_vec = rel_stats_dict[relname];

        for (int col : relevant_columns_idxs) {
            std::vector<int> col_domain = rel_stats_vec[col].domain;
            std::string fname = "./tpcds/domains/" + relname + "_col_" + std::to_string(col) + ".txt";

            std::ifstream file(fname);

            if (!file) {
                std::cerr << "Error opening domain file: " << fname << std::endl;
                continue;
            }

            std::string line;

            while (std::getline(file, line)) {
                if(line.empty()) continue;
                int value = std::stoi(line);
                rel_stats_dict[relname][col].domain.push_back(value);
            }

            file.close();
        }
    }
}


double decode_double(Integer encrypted_int64){
    long long unencrypted = encrypted_int64.reveal<int64_t>();
    double true_float;
    memcpy(&true_float, &unencrypted, sizeof(double));
    return true_float;
}

void decode_and_print_relation(SecureRelation rel, GlobalStringEncoder encoder, std::map<string,std::vector<int>> schema_dict, std::vector<string> relnames, std::vector<std::vector<int>> relevant_columns){
    std::vector<int> new_schema;
    for (int j = 0; j < relnames.size(); j++){
        string relname = relnames[j];
        std::vector<int> rel_schema = schema_dict[relname];
        std::vector<int> rel_relevant_columns = relevant_columns[j];
        for(int i : rel_relevant_columns){
            //std::cout << rel_schema[i] << "\n";
            new_schema.push_back(rel_schema[i]);
        }
    }
    std::cout << "Printing partially (i.e subset of columns) scanned relation:" << "\n";
    int true_size = 0;
    new_schema = {0, 0, 0, 0, 0, 3};
    for (size_t row = 0; row < rel.columns[0].size(); row++) {
        //std::cout << "Row number: " << row << endl;
        int flag = rel.flags[row].reveal<int>();
        if (flag){
            true_size++;
            for (int col: relevant_columns[0]) {
                //std::cout << "Col number: " << col << endl;
                //std::cout << rel.columns[col][row].reveal<int>() << "\n";
                switch(new_schema[col]){
                    case 0:
                        std::cout << rel.columns[col][row].reveal<int>() << "\t";
                        break;
                    case 1:
                        std::cout << rel.columns[col][row].reveal<int>() << "\t";
                        break;
                    case 2:
                        std::cout << decode_double(rel.columns[col][row]) << "\t";
                        break;
                    case 3:
                        std::cout << encoder.decode(rel.columns[col][row].reveal<uint32_t>()) << "\t";
                        break;
                }
            
            } std::cout << "| Flag: " << rel.flags[row].reveal<int>() << "\n";
        }
    
    } 
    std::cout << "Total number of rows: " << rel.columns[0].size() << endl;
    std::cout << "True size of the result: " << true_size << std::endl;
        
}



void get_public_string_encoding(GlobalStringEncoder &encoder){
    // The name of your CSV file
    std::string file_name = "tpcds_string_mapping.csv"; 

    // Open the CSV file for reading
    std::ifstream file(STRING_MAPPING_FILENAME);

    // Check if the file was opened successfully
    if (!file.is_open()) {
        std::cerr << "Error opening file: " << file_name << std::endl;
        return;
    }

    std::string line;
    // Read each line of the file
    while (std::getline(file, line)) {
        std::stringstream ss(line);
        std::string int_str, string_val;

        // Extract the integer part (before the first "|")
        if (std::getline(ss, int_str, '|')) {
            // Extract the string part (rest of the line after the "|")
            if (std::getline(ss, string_val)) {
                encoder.encode(string_val);
            }
        }
    }

    // Close the file
    file.close();
}

//assumes join attribute is column 0
std::vector<SecureRelation> bucketize(const SecureRelation& rel, const std::vector<std::pair<int, int>>& index,
    const std::vector<std::pair<int, int>>& range) {
    std::vector<SecureRelation> buckets;
    //Integer dummy_val(32,-1,PUBLIC);
    int bucket_idx = 0;
    for (const auto& idx_pair : index) {
        int start_idx = idx_pair.first;
        if ( start_idx!= 0){ start_idx = start_idx - 1;}
        int end_idx = idx_pair.second - 1;
        int bucket_size = end_idx - start_idx + 1;
        
        SecureRelation bucket(rel.columns.size(), bucket_size);
        
        for (size_t col = 0; col < rel.columns.size(); col++) {
            for (int row = start_idx; row <= end_idx; row++) {
                bucket.columns[col][row - start_idx] = rel.columns[col][row];
            }
        }

        Integer lower(32, range[bucket_idx].first, PUBLIC);
        Integer upper(32,range[bucket_idx].second,PUBLIC);
        for (int row = start_idx; row <= end_idx; row++) {
            Integer jatt = bucket.columns[0][row - start_idx];
            emp::Bit lower_check = (jatt >= lower);
            emp::Bit upper_check = (jatt < upper);
            emp::Bit in_range = lower_check & upper_check;
            emp::Integer result(1, 0, PUBLIC);
            result.bits[0] = in_range;  
            //std::cout << jatt.reveal<int>() << ", " << lower_check.reveal<bool>() << ", " << upper_check.reveal<bool>() << ", " << in_range.reveal<bool>() << ", " << result.reveal<int>() << endl;
            bucket.flags[row - start_idx] = result;
        }
        //if (bucket_idx==1){bucket.print_relation("Bin rows pre-filter: ");}
        buckets.push_back(bucket);
        bucket_idx++;
    }
    return buckets;
}

int main(int argc, char** argv) {

    // 1. Get port and party information from user
    // do not completely understand this part but using it as black box for now
    int port, party;
    parse_party_and_port(argv, &party, &port);

    NetIO* io = new NetIO(party == ALICE ? nullptr : "127.0.0.1", port);
    setup_semi_honest(io, party);


    //2. Create and initialize a large relation

    std::vector<std::string> tpcds_tables = {
    "store_sales",
    "catalog_sales",
    "web_sales",
    "item",
    "inventory"
    };  

    std::vector<int> tpcds_numcols = {
    2,2,1,1,2
    }; 

    std::vector<int> num_rows = {
    1000, 1000, 1000, 1000, 1000
    };


    //3. Get relations
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<int>> schema_dict;
    std::map<string, int> tpch_numcols_dict;
    for(int i =0; i < NUM_TABLES; i++){
        string relname = tpcds_tables[i];
        int numcols = tpcds_numcols[i];
        tpch_numcols_dict[relname] = numcols;
        rels_dict[relname] = new SecureRelation(numcols, 0);
        std::vector<int> schema;
        schema_dict[tpcds_tables[i]] = schema;
    }


    GlobalStringEncoder encoder;
    get_public_string_encoding(encoder);
    get_relations(party, tpcds_numcols, num_rows, rels_dict, encoder, schema_dict);
    //load_domains(rel_stats_dict, tpcds_tables, relevant_columns_idxs);


    std::vector<std::pair<int,int>> jatt_domain = { {1,2000}, {2000,4000}, {4000,6000}, {6000,8000}, {8000,10000}, {10000,12000}, {12000,14000}, {14000,16000}, {16000,18000} };
    std::vector<std::pair<int,int>> ss1d_index = { {0,112}, {97,244}, {217,374}, {334,506}, {453,626}, {559,739}, {658,856}, {760,959}, {848,1000} };
    std::vector<int> ss2dh_over = {  18, 19, 16, 15, 18, 17, 19, 10, 17 };
    std::vector<SecureRelation> ssbuckets = bucketize(*rels_dict["store_sales"], ss1d_index, jatt_domain);
    FilterOperatorSyscat* f1 = new FilterOperatorSyscat(1, Integer(32, 17, PUBLIC), "eq");
    auto start_time = std::chrono::high_resolution_clock::now();
    std::vector<SecureRelation> f1outputs;
    for( int i = 0; i < 9; i++){
        f1->card_est = ss2dh_over[i];
        SecureRelation bin_output = f1->execute(ssbuckets[i]);
        f1outputs.push_back(bin_output);
    }
    //SecureRelation f1output = f1->execute(*rels_dict["store_sales"]);
    auto end_time = std::chrono::high_resolution_clock::now();
    //auto duration_filter = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Filter 1 runtime: "<< duration_us << " micro_sec" << std::endl;


    std::vector<std::pair<int,int>> cs1d_index = { {0,108}, {94,217}, {188,337}, {293,455}, {397,569}, {498,709}, {623,838}, {737,952}, {836,1000} };
    std::vector<int> cs2dh_over = {  15, 16, 15, 16, 20, 17, 20, 15, 14 };
    std::vector<SecureRelation> csbuckets = bucketize(*rels_dict["catalog_sales"], cs1d_index, jatt_domain);
    FilterOperatorSyscat* f2 = new FilterOperatorSyscat(1, Integer(32, 17, PUBLIC), "eq");
    start_time = std::chrono::high_resolution_clock::now();
    std::vector<SecureRelation> f2outputs;
    for( int i = 0; i < 9; i++){
        f2->card_est = cs2dh_over[i];
        SecureRelation bin_output = f2->execute(csbuckets[i]);
        f2outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Filter 2 runtime: "<< duration_us << " micro_sec" << std::endl;
    

    EquiJoinOperatorSyscat* j1 = new EquiJoinOperatorSyscat(0,0);
    std::vector<SecureRelation> j1outputs;
    start_time = std::chrono::high_resolution_clock::now();
    for( int i = 0; i < 9; i++){
        j1->card1 = ss2dh_over[i]; j1->card2 = cs2dh_over[i]; j1->mf1 = 8; j1->mf2 = 5;
        SecureRelation bin_output = j1->execute(f1outputs[i], f2outputs[i]);
        j1outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 1 runtime: "<< duration_us << " micro_sec" << std::endl;

    std::vector<std::pair<int,int>> ws1d_index = { {0,113}, {98,241}, {211,373}, {328,493}, {436,607}, {536,717}, {631,831}, {730,947}, {830,1000} };
    std::vector<int> ws1dh_over ={  113, 128, 132, 120, 114, 110, 114, 116, 114 };
    std::vector<SecureRelation> wsbuckets = bucketize(*rels_dict["web_sales"], ws1d_index, jatt_domain);

    EquiJoinOperatorSyscat* j2 = new EquiJoinOperatorSyscat(0,0);
    std::vector<SecureRelation> j2outputs;
    start_time = std::chrono::high_resolution_clock::now();
    for( int i = 0; i < 9; i++){
        j2->card1 = j1outputs[i].flags.size(); j2->card2 = ws1dh_over[i]; j2->mf1 = 8*5; j2->mf2 = 9;
        SecureRelation bin_output = j2->execute(j1outputs[i], wsbuckets[i]);
        std::cout << "Bin size: " << bin_output.flags.size() << endl;
        j2outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 2 runtime: "<< duration_us << " micro_sec" << std::endl;

    std::vector<std::pair<int,int>> item1d_index = { {0,117}, {103,237}, {209,365}, {325,485}, {429,609}, {536,733}, {643,842}, {735,954}, {831,1000} };
    std::vector<int> item1dh_over = {  117, 120, 128, 120, 124, 124, 109, 112, 116 };
    std::vector<SecureRelation> itembuckets = bucketize(*rels_dict["item"], item1d_index, jatt_domain);

    EquiJoinOperatorSyscat* j3 = new EquiJoinOperatorSyscat(0,0);
    std::vector<SecureRelation> j3outputs;
    start_time = std::chrono::high_resolution_clock::now();
    for( int i = 0; i < 9; i++){
        j3->card1 = j2outputs[i].flags.size(); j3->card2 = item1dh_over[i]; j3->mf1 = 8*5*9; j3->mf2 = 1;
        SecureRelation bin_output = j3->execute(j2outputs[i], itembuckets[i]);
        std::cout << "Bin size: " << bin_output.flags.size() << endl;
        j3outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 3 runtime: "<< duration_us << " micro_sec" << std::endl;


    std::vector<std::pair<int,int>> inv1d_index = { {0,120}, {101,238}, {199,349}, {295,462}, {395,586}, {501,705}, {604,826}, {710,955}, {824,1000} };
    std::vector<int> inv2dh_over = {  23, 15, 15, 21, 23, 17, 21, 21, 19 };
    std::vector<SecureRelation> invbuckets = bucketize(*rels_dict["inventory"], inv1d_index, jatt_domain);
    FilterOperatorSyscat* f3 = new FilterOperatorSyscat(1, Integer(32, 100, PUBLIC), "eq");
    start_time = std::chrono::high_resolution_clock::now();
    std::vector<SecureRelation> f3outputs;
    for( int i = 0; i < 9; i++){
        f3->card_est = inv2dh_over[i];
        SecureRelation bin_output = f3->execute(invbuckets[i]);
        f3outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Filter 3 runtime: "<< duration_us << " micro_sec" << std::endl;

    EquiJoinOperatorSyscat* j4 = new EquiJoinOperatorSyscat(0,0);
    std::vector<SecureRelation> j4outputs;
    start_time = std::chrono::high_resolution_clock::now();
    for( int i = 0; i < 9; i++){
        j4->card1 = j3outputs[i].flags.size(); j4->card2 = inv2dh_over[i]; j4->mf1 = 8*5*9*1; j4->mf2 = 6;
        SecureRelation bin_output = j4->execute(j3outputs[i], invbuckets[i]);
        std::cout << "Bin size: " << bin_output.flags.size() << endl;
        j4outputs.push_back(bin_output);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 4 runtime: "<< duration_us << " micro_sec" << std::endl;

    start_time = std::chrono::high_resolution_clock::now();
    CountOperator* agg = new CountOperator();
    Integer cnt(32,0,PUBLIC);
    for( int i = 0; i < 9; i++){
        SecureRelation bin_output = agg->execute(j4outputs[i]);
        cnt = cnt + bin_output.columns[0][0];
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Count runtime: "<< duration_us << " micro_sec" << std::endl;
    std::cout << "Aggregate answer: " << cnt.reveal<int>() << endl;
    std::cout << "Peak Memory: " << getPeakMemoryBytes() << " bytes\n";
   

    io->flush();




    delete io;
    return 0;
}

