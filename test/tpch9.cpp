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

#define NUM_OF_ROWS 5




void get_relations(int party, std::vector<int> num_cols, std::vector<int> alice_rows, std::vector<int> bob_rows, std::map<string, SecureRelation*> &rels_dict, GlobalStringEncoder &encoder, std::map<string,std::vector<int>> &schema_dict){
    std::vector<std::string> tpch_tables = {
    "customer",
    "orders",
    "lineitem",
    "supplier",
    "nation",
    "region",
    "part",
    "partsupp"
    };  
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < 8; i++){
        relname = tpch_tables[i];
        std::string fname = party==BOB ? "tpch_data/bob_" +relname +".csv": "tpch_data/alice_" + relname +".csv";  
        ScanOperator s = ScanOperator(fname, num_cols[i], alice_rows[i], bob_rows[i], encoder);
        s.delimiter = '|';
        s.alice_size = alice_rows[i];
        s.execute(*rels_dict[relname], party); // get histogram also, non-emp
        schema_dict[relname] = rels_dict[relname]->col_types;
        //rels_dict[relname]->print_relation("Testing Scanner: \n");
        
    }
   
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_scan = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    std::cout << "Time taken to scan relations: " << duration_scan << " ms" << std::endl;
}

void load_domains(std::map<std::string, std::vector<Stats>>& rel_stats_dict,const std::vector<std::string>& tpch_tables){

    for (const std::string& relname : tpch_tables) {

        std::vector<Stats> rel_stats_vec = rel_stats_dict[relname];
        int num_cols = rel_stats_vec.size();

        for (size_t col = 0; col < num_cols; col++) {
            std::vector<int> col_domain = rel_stats_vec[col].domain;
            std::string fname = "./tpch_data/domains/" +  relname + "_col_" + std::to_string(col) + ".txt";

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

void decode_and_print_relation(SecureRelation rel, GlobalStringEncoder encoder, std::map<string,std::vector<int>> schema_dict, std::vector<string> relnames){
    std::vector<int> new_schema;
    for (string relname: relnames){
        std::vector<int> rel_schema = schema_dict[relname];
        for(int i = 0; i < rel_schema.size(); i++){
            //std::cout << rel_schema[i] << "\n";
            new_schema.push_back(rel_schema[i]);
        }
    }
    std::cout << "TPC-H query 5 result:" << "\n";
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



void tpch_q9_prev_ops(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict){
    // ((((((region ⋈ nation) ⋈ supplier) ⋈ lineitem) ⋈ partsupp) ⋈ part_filtered) ⋈ orders)

    planNode *p = new planNode(rels_dict["part"]);        // 9 cols
    planNode *ps = new planNode(rels_dict["partsupp"]);   // 5 cols
    planNode *l = new planNode(rels_dict["lineitem"]);    // 16 cols
    planNode *o = new planNode(rels_dict["orders"]);      // 9 cols
    planNode *s = new planNode(rels_dict["supplier"]);    // 7 cols
    planNode *n = new planNode(rels_dict["nation"]);      // 4 cols
    planNode *r = new planNode(rels_dict["region"]);      // 3 cols

    // filter on part: p_name (col 1)
    string filter_val = "JUMBO PKG";
    uint32_t id = encoder.encode(filter_val);
    FilterOperator* p_filter_op = new FilterOperator(6, Integer(32, id, PUBLIC), "eq");
    planNode *p_filter = new planNode(p_filter_op, 1);
    p_filter->set_previous(*p, 1);
    

    //////////////////////////////////////////////////////////
    // STEP 1: r ⋈ n  (r_regionkey = n_regionkey)
    // r: col 0, n: col 2
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j1_op = new EquiJoinOperator(0, 2);
    planNode* j1 = new planNode(j1_op, r, n, 1);
    j1->set_previous(*r, 1);
    j1->set_previous(*n, 2);
    // result cols: 3 + 4 = 7

    //////////////////////////////////////////////////////////
    // STEP 2: (r⋈n) ⋈ s  (n_nationkey = s_nationkey)
    // n_nationkey = col 0 in n → becomes col 3 in j1
    // s_nationkey = col 3
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j2_op = new EquiJoinOperator(3, 3);
    planNode* j2 = new planNode(j2_op, j1, s, 1);
    j2->set_previous(*j1, 1);
    j2->set_previous(*s, 2);
    // result cols: 7 + 7 = 14

    //////////////////////////////////////////////////////////
    // STEP 3: ⋈ l  (s_suppkey = l_suppkey)
    // s_suppkey = col 0 in s → becomes col 7 in j2
    // l_suppkey = col 2
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j3_op = new EquiJoinOperator(7, 2);
    planNode* j3 = new planNode(j3_op, j2, l, 1);
    j3->set_previous(*j2, 1);
    j3->set_previous(*l, 2);
    // result cols: 14 + 16 = 30

    //////////////////////////////////////////////////////////
    // STEP 4: ⋈ ps  (l_partkey = ps_partkey AND l_suppkey = ps_suppkey)
    // Using ONE key (your operator is single-key):
    // l_partkey = col 1 in l → becomes col 14 + 1 = 15 in j3
    // ps_partkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j4_op = new EquiJoinOperator(15, 0);
    planNode* j4 = new planNode(j4_op, j3, ps, 1);
    j4->set_previous(*j3, 1);
    j4->set_previous(*ps, 2);
    // result cols: 30 + 5 = 35

    //////////////////////////////////////////////////////////
    // STEP 5: ⋈ p  (ps_partkey = p_partkey)
    // ps_partkey = col 0 in ps → becomes col 30 in j4
    // p_partkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j5_op = new EquiJoinOperator(30, 0);
    planNode* j5 = new planNode(j5_op, j4, p_filter, 1);
    j5->set_previous(*j4, 1);
    j5->set_previous(*p_filter, 2);
    // result cols: 35 + 9 = 44

    //////////////////////////////////////////////////////////
    // STEP 6: ⋈ o  (l_orderkey = o_orderkey)
    // l_orderkey = col 0 in l → in j3 it was col 14
    // j4, j5 preserve that position → still col 14
    // o_orderkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperator* j6_op = new EquiJoinOperator(14, 0);
    planNode* j6 = new planNode(j6_op, j5, o, 1);
    j6->set_previous(*j5, 1);
    j6->set_previous(*o, 2);

    //Record runtime
    auto start_time = std::chrono::high_resolution_clock::now();
    SecureRelation* query_output;
    for(int i= 0; i < 1; i++){
        //query_output = j6_op->get_output();
    }
    //(*query_output).print_relation("Testing query output: ");
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_filter_by_fixed_value = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    //query_output->print_relation("Decrypted query output:");
    std::vector<string> relnames = {"customer", "orders", "lineitem", "nation"};
    //decode_and_print_relation(*query_output, encoder, schema_dict, relnames);
    std::cout << "String Join query runtime oblivious case: " << duration_us << " micro_sec" << std::endl;

}


void tpch_q9_dp_ops(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict,std::map<string, std::vector<Stats>> rel_stats_dict){
    // ((((((region ⋈ nation) ⋈ supplier) ⋈ lineitem) ⋈ partsupp) ⋈ part_filtered) ⋈ orders)

    planNode *p = new planNode(rels_dict["part"]);        // 9 cols
    planNode *ps = new planNode(rels_dict["partsupp"]);   // 5 cols
    planNode *l = new planNode(rels_dict["lineitem"]);    // 16 cols
    planNode *o = new planNode(rels_dict["orders"]);      // 9 cols
    planNode *s = new planNode(rels_dict["supplier"]);    // 7 cols
    planNode *n = new planNode(rels_dict["nation"]);      // 4 cols
    planNode *r = new planNode(rels_dict["region"]);      // 3 cols

    // filter on part: p_name (col 1)
    string filter_val = "JUMBO PKG";
    uint32_t id = encoder.encode(filter_val);
    FilterOperatorSyscat* p_filter_op = new FilterOperatorSyscat(6, Integer(32, id, PUBLIC), "eq", &rel_stats_dict["part"][6]);
    std::cout << "Filter selectivity: " << p_filter_op->selectivity << endl;
    planNode *p_filter = new planNode(p_filter_op, p_filter_op->selectivity);
    p_filter->set_previous(*p, 1);
    //std::cout << "Filter ID: " << id << endl;
    //rels_dict["part"]->print_relation("Part relation integer encoding: ");

    //////////////////////////////////////////////////////////
    // STEP 1: r ⋈ n  (r_regionkey = n_regionkey)
    // r: col 0, n: col 2
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j1_op = new EquiJoinOperatorSyscat(0, 2, &rel_stats_dict["region"][0], &rel_stats_dict["nation"][2]);
    std::cout << "Join 1 selectivity: " << j1_op->selectivity << endl;
    planNode* j1 = new planNode(j1_op, r, n, j1_op->selectivity);
    j1->set_previous(*r, 1);
    j1->set_previous(*n, 2);
    // result cols: 3 + 4 = 7

    //////////////////////////////////////////////////////////
    // STEP 2: (r⋈n) ⋈ s  (n_nationkey = s_nationkey)
    // n_nationkey = col 0 in n → becomes col 3 in j1
    // s_nationkey = col 3
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j2_op = new EquiJoinOperatorSyscat(3, 3, &rel_stats_dict["nation"][0], &rel_stats_dict["supplier"][3]);
    std::cout << "Join 2 selectivity: " << j2_op->selectivity << endl;
    planNode* j2 = new planNode(j2_op, j1, s, j2_op->selectivity);
    j2->set_previous(*j1, 1);
    j2->set_previous(*s, 2);
    // result cols: 7 + 7 = 14

    //////////////////////////////////////////////////////////
    // STEP 3: ⋈ l  (s_suppkey = l_suppkey)
    // s_suppkey = col 0 in s → becomes col 7 in j2
    // l_suppkey = col 2
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j3_op = new EquiJoinOperatorSyscat(7, 2,  &rel_stats_dict["supplier"][0], &rel_stats_dict["lineitem"][2]);
    std::cout << "Join 3 selectivity: " << j3_op->selectivity << endl;
    planNode* j3 = new planNode(j3_op, j2, l, j3_op->selectivity);
    j3->set_previous(*j3, 1);
    j3->set_previous(*l, 2);
    // result cols: 14 + 16 = 30

    //////////////////////////////////////////////////////////
    // STEP 4: ⋈ ps  (l_partkey = ps_partkey AND l_suppkey = ps_suppkey)
    // Using ONE key (your operator is single-key):
    // l_partkey = col 1 in l → becomes col 14 + 1 = 15 in j3
    // ps_partkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j4_op = new EquiJoinOperatorSyscat(15, 0,  &rel_stats_dict["lineitem"][1], &rel_stats_dict["partsupp"][0]);
    std::cout << "Join 4 selectivity: " << j4_op->selectivity << endl;
    planNode* j4 = new planNode(j4_op, j3, ps, j4_op->selectivity);
    j4->set_previous(*j3, 1);
    j4->set_previous(*ps, 2);
    // result cols: 30 + 5 = 35

    //////////////////////////////////////////////////////////
    // STEP 5: ⋈ p  (ps_partkey = p_partkey)
    // ps_partkey = col 0 in ps → becomes col 30 in j4
    // p_partkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j5_op = new EquiJoinOperatorSyscat(30, 0,  &rel_stats_dict["partsupp"][0], &rel_stats_dict["part"][0]);
    std::cout << "Join 5 selectivity: " << j5_op->selectivity << endl;
    planNode* j5 = new planNode(j5_op, j4, p_filter, j5_op->selectivity);
    j5->set_previous(*j4, 1);
    j5->set_previous(*p_filter, 2);
    // result cols: 35 + 9 = 44

    //////////////////////////////////////////////////////////
    // STEP 6: ⋈ o  (l_orderkey = o_orderkey)
    // l_orderkey = col 0 in l → in j3 it was col 14
    // j4, j5 preserve that position → still col 14
    // o_orderkey = col 0
    //////////////////////////////////////////////////////////
    EquiJoinOperatorSyscat* j6_op = new EquiJoinOperatorSyscat(14, 0,  &rel_stats_dict["lineitem"][0], &rel_stats_dict["order"][0]);
    std::cout << "Join 6 selectivity: " << j6_op->selectivity << endl;
    planNode* j6 = new planNode(j6_op, j5, o, j6_op->selectivity);
    j6->set_previous(*j5, 1);
    j6->set_previous(*o, 2);


    //Record runtime
    auto start_time = std::chrono::high_resolution_clock::now();
    SecureRelation* query_output;
    /*for(int i= 0; i < 1; i++){
        query_output = jNode3->get_output();
    }
    //(*query_output).print_relation("Testing query output: ");
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_filter_by_fixed_value = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    //query_output->print_relation("Decrypted query output:");
    std::vector<string> relnames = {"customer", "orders", "lineitem", "nation"};
    //decode_and_print_relation(*query_output, encoder, schema_dict, relnames);
    std::cout << "String Join query runtime dp case: " << duration_us << " micro_sec" << std::endl;*/

}



void get_public_string_encoding(GlobalStringEncoder &encoder){
    // The name of your CSV file
    std::string file_name = "string_mapping.csv"; 

    // Open the CSV file for reading
    std::ifstream file(file_name);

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

        // Extract the integer part (before the first comma)
        if (std::getline(ss, int_str, '|')) {
            // Extract the string part (rest of the line after the comma)
            if (std::getline(ss, string_val)) {
                encoder.encode(string_val);
            }
        }
    }

    // Close the file
    file.close();
}


int main(int argc, char** argv) {

    // 1. Get port and party information from user
    // do not completely understand this part but using it as black box for now
    int port, party;
    parse_party_and_port(argv, &party, &port);

    NetIO* io = new NetIO(party == ALICE ? nullptr : "127.0.0.1", port);
    setup_semi_honest(io, party);


    //2. Create and initialize a large relation

    std::vector<std::string> tpch_tables = {
    "customer",
    "orders",
    "lineitem",
    "supplier",
    "nation",
    "region",
    "part",
    "partsupp"
    };  

    std::vector<int> tpch_numcols = {
    8,
    9,
    16,
    7,
    4,
    3,
    9,
    5
    }; 

    // how many rows does Alice contribute
    std::vector<int> alice_rows = {
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    13,
    3,
    NUM_OF_ROWS,
    NUM_OF_ROWS
    };
    
    // how many rows does Bob contribute
    std::vector<int> bob_rows = {
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    12,
    2,
    NUM_OF_ROWS,
    NUM_OF_ROWS
    };


    //3. Get relations
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<Stats>> rel_stats_dict;
    std::map<string, std::vector<int>> schema_dict;
    std::map<string, int> tpch_numcols_dict;
    for(int i =0; i < 8; i++){
        string relname = tpch_tables[i];
        int numcols = tpch_numcols[i];
        tpch_numcols_dict[relname] = numcols;
        rels_dict[relname] = new SecureRelation(numcols, 0);
        rel_stats_dict[relname] = std::vector<Stats>(numcols);
        std::vector<int> schema;
        schema_dict[tpch_tables[i]] = schema;
    }
        

    GlobalStringEncoder encoder;
    get_public_string_encoding(encoder);
    get_relations(party, tpch_numcols, alice_rows, bob_rows, rels_dict, encoder, schema_dict);
    load_domains(rel_stats_dict, tpch_tables);
    get_noisy_relation_statistics(rels_dict, tpch_numcols_dict, party, rel_stats_dict);

    /*for(int i = 0; i < rel_stats_dict["lineitem"][0].domain.size(); i++){
        std::cout << "Customer " << rel_stats_dict["lineitem"][0].domain[i] << " true count and noisy count in lineitem: " << rel_stats_dict["lineitem"][0].mcf_priv[i].reveal<int>() << ", " << rel_stats_dict["lineitem"][0].mcf_noisy[i] << endl;
        //std::cout << "Customer " << rel_stats_dict["lineitem"][0].domain[i] << " true count in lineitem: " << rel_stats_dict["lineitem"][0].mcf_priv[i].reveal<int>() << endl;
        //std::cout << rel_stats_dict["lineitem"][0].mcf_noisy.size() << endl;
    }*/
    
    std::map<string, std::vector<int>> example_schema_dict; example_schema_dict["lineitem"] = schema_dict["lineitem"];
    //decode_and_print_relation(*rels_dict["lineitem"], encoder, example_schema_dict, {"lineitem"});
    
    

    //4. Build DP System Catalog (Use DPOptimizer to add noise to counts)
    /*std::map<string, std::vector<Stats>> rel_stats_dict;
    for(int i = 0; i < 5; i++){
        string relname = tpch_tables[i];
        rel_stats_dict[relname] = std::vector<Stats>(num_cols);
    }
    get_noisy_relation_statistics(rels_dict, num_cols_dict, party, rel_stats_dict);*/

    //7. run query

    // previous ops
    //std::cout << "TPCH Q5 Oblivious run: " << endl;
    //tpch_q5_prev_ops(rels_dict, encoder, schema_dict);
    string filter_val = "JUMBO PKG";
    uint32_t id = encoder.encode(filter_val);
    std::cout << "Filter ID: " << id << endl;
    for(int i = 0; i < 3; i++){
        std::cout << "\nNoise addition iteration " << i << ": " << endl;
        get_noisy_relation_statistics(rels_dict, tpch_numcols_dict, party, rel_stats_dict);
        std::cout << "TPCH Q9 DP run " << i << ": "<< endl;
        tpch_q9_dp_ops(rels_dict, encoder, schema_dict, rel_stats_dict);
        
        
    }
    //std::cout << "Total rows: " << rel_stats_dict["part"][6].num_rows << endl;
    //tpch_q9_dp_ops(rels_dict, encoder, schema_dict, rel_stats_dict);
    
  
    io->flush();




    delete io;
    return 0;
}

/*
SELECT
    n.n_name,
    SUM(l.l_extendedprice * (1 - l.l_discount) - ps.ps_supplycost * l.l_quantity) AS profit
FROM
    part p
JOIN partsupp ps  ON p.p_partkey = ps.ps_partkey
JOIN lineitem l   ON ps.ps_partkey = l.l_partkey
                 AND ps.ps_suppkey = l.l_suppkey
JOIN orders o     ON l.l_orderkey = o.o_orderkey
JOIN supplier s   ON l.l_suppkey = s.s_suppkey
JOIN nation n     ON s.s_nationkey = n.n_nationkey
JOIN region r     ON n.n_regionkey = r.r_regionkey
WHERE
    p.p_container LIKE 'JUMBO PKG'
GROUP BY
    n.n_name;
*/

/*std::vector<int> ncv = rel_stats_dict["part"][6].mcf_noisy;
        std::vector<int> dom = rel_stats_dict["part"][6].domain;
        for(int j = 0; j < ncv.size(); j++){
            int vid = dom[j];
            if (vid == id) std::cout << "Value: " << dom[j] << " Noisy count: " << ncv[j] << endl;
        }
*/