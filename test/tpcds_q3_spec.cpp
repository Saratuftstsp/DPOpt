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
#include "core/op_scanner_ss.hpp"
#include "core/global_string_encoder.hpp"
#include <tuple>
#include <sys/resource.h>
#include <numeric>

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
    1000, 1000, 1, 1, 1000
    };


    //3. Get relations
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<Stats>> rel_stats_dict;
    std::map<string, std::vector<int>> schema_dict;
    std::map<string, int> tpch_numcols_dict;
    for(int i =0; i < NUM_TABLES; i++){
        string relname = tpcds_tables[i];
        int numcols = tpcds_numcols[i];
        tpch_numcols_dict[relname] = numcols;
        rels_dict[relname] = new SecureRelation(numcols, 0);
        rel_stats_dict[relname] = std::vector<Stats>(numcols);
        std::vector<int> schema;
        schema_dict[tpcds_tables[i]] = schema;
    }


    GlobalStringEncoder encoder;
    //get_public_string_encoding(encoder);
    get_relations(party, tpcds_numcols, num_rows, rels_dict, encoder, schema_dict);
    //load_domains(rel_stats_dict, tpcds_tables, relevant_columns_idxs);


    //std::vector<std::pair<int,int>> jatt_domain = { {1,2000}, {2000,4000}, {4000,6000}, {6000,8000}, {8000,10000}, {10000,12000}, {12000,14000}, {14000,16000}, {16000,18000} };
    //std::vector<std::pair<int,int>> ss1d_index = { {0,183}, {11,387}, {60,596}, {105,804}, {147,988}, {177,1000}, {200,1000}, {224,1000}, {239,1000} };
    std::vector<int> ss2dh_over = {  89, 88, 92, 86, 89, 85, 84, 86, 85 };
    //std::vector<SecureRelation> ssbuckets = bucketize(*rels_dict["store_sales"], ss1d_index, jatt_domain);
    FilterOperatorSyscat* f1 = new FilterOperatorSyscat(1, Integer(32, 17, PUBLIC), "eq");
    auto start_time = std::chrono::high_resolution_clock::now();
    f1->card_est = std::accumulate(ss2dh_over.begin(), ss2dh_over.end(), 0);
    SecureRelation f1output = f1->execute(*rels_dict["store_sales"]);
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Pre-filter size: "<< rels_dict["store_sales"]->flags.size() << std::endl;
    std::cout << "Filter 1 size: "<< f1output.flags.size() << std::endl;
    std::cout << "Filter 1 runtime: "<< duration_us << " micro_sec" << std::endl;


    //std::vector<std::pair<int,int>> cs1d_index = { {0,184}, {22,358}, {49,549}, {82,745}, {121,930}, {143,1000}, {197,1000}, {238,1000}, {262,1000} };
    std::vector<int> cs2dh_over = {  93, 84, 91, 84, 92, 99, 92, 90, 88 };
    //std::vector<SecureRelation> csbuckets = bucketize(*rels_dict["catalog_sales"], cs1d_index, jatt_domain);
    FilterOperatorSyscat* f2 = new FilterOperatorSyscat(1, Integer(32, 17, PUBLIC), "eq");
    start_time = std::chrono::high_resolution_clock::now();
    f2->card_est = std::accumulate(cs2dh_over.begin(), cs2dh_over.end(), 0);
    SecureRelation f2output = f2->execute(*rels_dict["catalog_sales"]);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Pre-filter size: "<< rels_dict["catalog_sales"]->flags.size() << std::endl;
    std::cout << "Filter 2 size: "<< f2output.flags.size() << std::endl;
    std::cout << "Filter 2 runtime: "<< duration_us << " micro_sec" << std::endl;
    

    EquiJoinOperatorSyscat* j1 = new EquiJoinOperatorSyscat(0,0);
    start_time = std::chrono::high_resolution_clock::now();
    SecureRelation j1output = j1->execute(f1output, f2output);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 1 size: "<< j1output.flags.size() << std::endl;
    std::cout << "Join 1 runtime: "<< duration_us << " micro_sec" << std::endl;

    //std::vector<std::pair<int,int>> ws1d_index = { {0,190}, {32,390}, {74,588}, {121,789}, {154,971}, {182,1000}, {198,1000}, {229,1000}, {261,1000} };
    std::vector<int> ws1dh_over = {  190, 200, 198, 201, 182, 176, 190, 192, 185 };
    int ws1dh_sum = std::accumulate(ws1dh_over.begin(), ws1dh_over.end(), 0);
    std::cout << "Web Sales 1dh (special) sum: " << ws1dh_sum << endl;

    EquiJoinOperatorSyscat* j2 = new EquiJoinOperatorSyscat(0,0);
    start_time = std::chrono::high_resolution_clock::now();
    SecureRelation j2output = j2->execute(f2output, *rels_dict["web_sales"]);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 2 size: "<< j2output.flags.size() << std::endl;
    std::cout << "Join 2 runtime: "<< duration_us << " micro_sec" << std::endl;

    EquiJoinOperatorSyscat* j3 = new EquiJoinOperatorSyscat(0,0);
    start_time = std::chrono::high_resolution_clock::now();
    SecureRelation j3output = j3->execute(j2output, *rels_dict["item"]);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 3 size: "<< j3output.flags.size() << std::endl;
    std::cout << "Join 3 runtime: "<< duration_us << " micro_sec" << std::endl;

    std::vector<int> inv2dh_over =  {  101, 85, 96, 92, 88, 88, 95, 101, 91 };
    int inv2dh_sum = std::accumulate(inv2dh_over.begin(), inv2dh_over.end(), 0);
    std::cout << "Inventory 2dh (special) sum: " << inv2dh_sum << endl;
    FilterOperatorSyscat* f3 = new FilterOperatorSyscat(1, Integer(32, 100, PUBLIC), "eq");
    start_time = std::chrono::high_resolution_clock::now();
    f3->card_est = std::accumulate(inv2dh_over.begin(), inv2dh_over.end(), 0);
    SecureRelation f3output = f3->execute(*rels_dict["inventory"]);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Pre-filter size: "<< rels_dict["inventory"]->flags.size() << std::endl;
    std::cout << "Filter 3 size: "<< f3output.flags.size() << std::endl;
    std::cout << "Filter 3 runtime: "<< duration_us << " micro_sec" << std::endl;

    EquiJoinOperatorSyscat* j4 = new EquiJoinOperatorSyscat(0,0);
    start_time = std::chrono::high_resolution_clock::now();
    SecureRelation j4output = j4->execute(j3output, f3output);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Join 4 size: "<< j3output.flags.size() << std::endl;
    std::cout << "Join 4 runtime: "<< duration_us << " micro_sec" << std::endl;

    start_time = std::chrono::high_resolution_clock::now();
    CountOperator* agg = new CountOperator();
    SecureRelation agg_output = agg->execute(j2output);
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Count runtime: "<< duration_us << " micro_sec" << std::endl;
    std::cout << "Aggregate answer: " << agg_output.columns[0][0].reveal<int>() << endl;

    Integer pad_count(32,0,PUBLIC);
    Integer increment(32,1,PUBLIC);
    Integer pad_val(32,-1,PUBLIC);
    for(int k = 0; k < j4output.columns[0].size(); k++){
        emp::Bit cond = (j4output.columns[0][k] == pad_val);
        emp::Bit f = j4output.flags[k][0];
        cond = cond & f;
        pad_count = emp::If(cond, pad_count+increment, pad_count);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Getting rid of padding runtime: "<< duration_us << " micro_sec" << std::endl;
    std::cout << "Padding with flag set to 1: "<< pad_count.reveal<int>() << std::endl;
    std::cout << "Peak Memory: " << getPeakMemoryBytes() << " bytes\n";
   

    io->flush();




    delete io;
    return 0;
}
