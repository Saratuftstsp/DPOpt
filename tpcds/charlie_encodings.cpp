#pragma once

#include "emp-sh2pc/emp-sh2pc.h"
#include "core/relation.hpp"
#include "core/op_filter.hpp"
#include "core/op_filter_syscat.hpp"
#include <iostream>
#include <string>
#include <chrono>

#include "core/op_equijoin_syscat.hpp"
#include "core/op_equijoin.hpp"
#include "core/op_idx_equijoin.hpp"  // Including the new header file
#include "core/stats.hpp"
#include <map>
#include <unordered_set>
#include "core/plan_node.hpp"
#include "core/op_scanner.hpp"
#include "core/dpoptimizer.hpp"
#include "core/parser/parser.hpp"
//#include "core/planner.hpp"
#include "core/costModel.hpp"
#include "core/global_string_encoder.hpp"
#include <tuple>

using namespace emp;

//#define NUM_OF_ROWS 2
#define NUM_TABLES 1
#define STRING_MAPPING_FILENAME "tpcds_q1_string_mapping.csv"



void get_relations(int party, std::vector<int> num_cols, std::vector<int> alice_rows, 
    std::vector<int> bob_rows, std::map<string, SecureRelation*> &rels_dict, GlobalStringEncoder &encoder, 
    std::map<string,std::vector<int>> &schema_dict, std::vector<std::vector<int>> relevant_columns){
    std::vector<std::string> tpcds_tables = {
    "store"
    };  
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < NUM_TABLES; i++){
        relname = tpcds_tables[i];
        std::string fname = party==BOB ? "/Users/saraalam/tpcds_data/" +relname +"_bob.dat": "/Users/saraalam/tpcds_data/" + relname +"_alice.dat";  
        ScanOperator s = ScanOperator(fname, num_cols[i], alice_rows[i], bob_rows[i], encoder);
        s.delimiter = '|';
        s.alice_size = alice_rows[i];
        s.execute(*rels_dict[relname], relevant_columns[i], party); // get histogram also, non-emp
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

/*void get_noisy_col_stats(int col_idx, std::vector<emp::Integer> column, int datatype, int party, Stats &s){
    //1. Make vector of all domain values using emp
    // and corresponding counts vector
    std::vector<int> vals;
    std::vector<Integer> vals_emp;
    std::vector<Integer> counts;
    emp::Integer alice_count(32, 0, ALICE);
    emp::Integer bob_count(32, 0, BOB);
    // this is not secure, need to collect and pass in the public domain vector
    for(int i = 0; i < column.size(); i++){
        //if (std::find(vals_emp.begin(), vals_emp.end(), column[i]) == vals_emp.end()) { //problem line
            vals_emp.push_back(column[i]);
            emp::Integer count = alice_count + bob_count;
            counts.push_back(count);
        //}  
    }


    //2. For each data value, evaluate predicate checking equality with each domain value
    //   and add to count
    for(int i = 0; i < column.size(); i++){
       for(int j = 0; j < counts.size(); j++){
            std::vector<emp::Bit> bit_bool;
            bit_bool.push_back(column[i].equal(vals_emp[j]));
            emp::Integer increment(1, 0, PUBLIC);
            increment[0] = bit_bool[0];
            counts[j] = counts[j] + increment;
       }
    }

    //3. Add noise and find top-k

    //4. populate stats object
    s.column_index = col_idx; //the index of the column for which these statistics are collected
    s.num_rows = column.size();
    s.ndistinct = -1; //leave as -1 for now, will assign after adding noise
    bool diffp = 0;

}*/

void get_noisy_relation_statistics(std::map<string, SecureRelation*> &rels_dict, std::map<string, int> num_cols_dict, int party, std::map<string, std::vector<Stats>> &noisy_rel_stats){
    DPOptimizer dpopt;
    for (const auto& pair : rels_dict) {
        const std::string& relname = pair.first;   // the key (string)
        SecureRelation* rel = pair.second;   // the value (pointer)
        //Idea: for each relation, pass in the columns and Stats objects to be populated
        dpopt.dpanalyze(num_cols_dict[relname], rel->columns, noisy_rel_stats[relname], party);
        //std::cout << relname << endl;
        //std::cout << noisy_rel_stats[relname][0].mcf_priv.size() << endl;
    }
    //std::cout << "Check" << endl;
    //std::cout << "Customer 1 count in lineitem: " << noisy_rel_stats["lineitem"][0].mcf_priv[0].reveal<int>() << endl;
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
    for (size_t row = 0; row < rel.columns[0].size(); row++) {
        //std::cout << "Row number: " << row << endl;
        int flag = rel.flags[row].reveal<int>();
        if (flag){
            true_size++;
            for (size_t col = 0; col < rel.columns.size(); col++) {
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



void tpch_q5_prev_ops(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict){
    planNode *testNode1 = new planNode(rels_dict["customer"]);
    testNode1->node_name = "rel1";
    /*rels_dict["customer"]->print_relation("Customer relation: ");
    Integer encrypted_int64 = rels_dict["customer"]->columns[5][0];
    long long unencrypted = encrypted_int64.reveal<int64_t>();
    double true_float;
    memcpy(&true_float, &unencrypted, sizeof(double));
    std::cout << true_float << "\n";*/
    //rels_dict["customer"]->print_relation("Customer rel:");
    

    planNode *testNode2 = new planNode(rels_dict["orders"]);
    testNode2->node_name = "rel2";
    //decode_and_print_relation(*rels_dict["orders"], encoder, schema_dict, {"orders"});
    
    
    planNode *testNode3 = new planNode(rels_dict["lineitem"]);
    testNode3->node_name = "rel3";
    //decode_and_print_relation(*rels_dict["lineitem"], encoder, schema_dict, {"lineitem"});
    

    planNode *testNode4 = new planNode(rels_dict["nation"]);
    testNode4->node_name = "rel4";

    string filter_val = "JORDAN";
    uint32_t id = encoder.encode(filter_val);
    FilterOperator* filter_op1 = new FilterOperator(1, Integer(32, id, PUBLIC), "eq");
    planNode *filterNode1 = new planNode(filter_op1, 1);
    filterNode1->node_name = "filter_1";
    filterNode1->set_previous(*testNode4, 1);

    EquiJoinOperator* jOp1 = new EquiJoinOperator(0, 1);
    planNode* jNode1 = new planNode(jOp1, testNode1, testNode2, 1);
    jNode1->node_name = "join_1";
    jNode1->set_previous(*testNode1, 1);
    jNode1->set_previous(*testNode2, 2);

    EquiJoinOperator* jOp2 = new EquiJoinOperator(8, 0);
    planNode* jNode2 = new planNode(jOp2, jNode1, testNode3, 1);
    jNode2->node_name = "join_2";
    jNode2->set_previous(*jNode1, 1);
    jNode2->set_previous(*testNode3, 2);

    EquiJoinOperator* jOp3 = new EquiJoinOperator(3, 0);
    planNode* jNode3 = new planNode(jOp3, jNode2, filterNode1, 1);
    jNode3->node_name = "join_3";
    jNode3->set_previous(*jNode2, 1);
    jNode3->set_previous(*filterNode1, 2);


    //Record runtime
    auto start_time = std::chrono::high_resolution_clock::now();
    SecureRelation* query_output;
    for(int i= 0; i < 1; i++){
        query_output = jNode3->get_output();
    }
    //(*query_output).print_relation("Testing query output: ");
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_filter_by_fixed_value = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    //query_output->print_relation("Decrypted query output:");
    std::vector<string> relnames = {"customer", "orders", "lineitem", "nation"};
    //decode_and_print_relation(*query_output, encoder, schema_dict, relnames);
    std::cout << "String Join query runtime oblivious case: " << duration_us << " micro_sec" << std::endl;
    std::cout << "BASE NODE CHECK: " << rels_dict["customer"]->flags.size() << endl;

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


int main(int argc, char** argv) {
    
    GlobalStringEncoder encoder;
    get_public_string_encoding(encoder);
    

    std::vector<Integer> secret_data_vec;
    std::vector<int> alice_shares = {3, 7, 4};
    std::vector<int> bob_shares = {5, 9, 3};
    for(int i = 0; i < 3; i ++){
        Integer charlie_val, alice_val, bob_val;
        if (party==ALICE){
            alice_val = Integer(32, alice_shares[i], ALICE);
            bob_val = Integer(32,0,BOB);
        }else{
            alice_val = Integer(32, 0, ALICE);
            bob_val = Integer(32,bob_shares[i],BOB);
        }
        secret_data_vec.push_back(alice_val + bob_val);
    }
    std::cout << "Charlie's secret data: " << endl;
    for (int i = 0; i < 3; i ++){
        std::cout << secret_data_vec[i].reveal<int>() << endl;
    }

    //Comparison checks
    int bin_start = 5; int bin_end = 9;
    Integer comparison_check;
    //expected: 1, 0, 1
    std::cout << "Comparison checks: " << endl;
    for (int i = 0; i < 3; i ++){
        emp::Bit cond1 = secret_data_vec[i] > Integer(32, 5, PUBLIC);
        emp::Bit cond2 = secret_data_vec[i] <= Integer(32, 9, PUBLIC);

        emp::Bit final_condition = cond1 & cond2;

        // Use the combined bit as the predicate for selection
        emp::Integer result = emp::If(final_condition, 
                                    Integer(32, 1, PUBLIC), 
                                    Integer(32, 0, PUBLIC));
        std::cout << result.reveal<int>() << endl;
    }
   
    
    
  
    io->flush();




    delete io;
    return 0;
}