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
#define distribution "zipfian"




void get_relations(int party, std::vector<int> num_cols, std::vector<int> alice_rows, std::vector<int> bob_rows, std::map<string, SecureRelation*> &rels_dict, GlobalStringEncoder &encoder, std::map<string,std::vector<int>> &schema_dict){
    std::vector<std::string> tables = {
    "rel0",
    "pareto_rel0",
    "_rel0",
    "_rel1",
    "_rel2",
    "_rel3"
    };
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < 5; i++){
        relname = tables[i];
        if (!relname.empty() && relname[0] == '_') {
            relname = distribution + relname;
        }

        std::string fname = party==BOB ? "rand_data/" +relname +"_bob.csv": "rand_data/" + relname +"_alice.csv";  
        ScanOperator s = ScanOperator(fname, num_cols[i], alice_rows[i], bob_rows[i], encoder);
        s.delimiter = ',';
        s.alice_size = alice_rows[i];
        s.execute(*rels_dict[relname], party); // get histogram also, non-emp
        schema_dict[relname] = rels_dict[relname]->col_types;
        //rels_dict[relname]->print_relation("Testing Scanner: \n");
        
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_scan = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    std::cout << "Time taken to scan relations: " << duration_scan << " ms" << std::endl;
}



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




void q1_plan1(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict,std::map<string, std::vector<Stats>> rel_stats_dict){
    planNode *testNode1 = new planNode(rels_dict["rel0"]);
    testNode1->node_name = "rel1";
    

    planNode *testNode2 = new planNode(rels_dict["pareto_rel0"]);
    testNode2->node_name = "rel2";
    
    
    planNode *testNode3 = new planNode(rels_dict[std::string(distribution)+"_rel1"]);
    testNode3->node_name = "rel3";
    

    planNode *testNode4 = new planNode(rels_dict[std::string(distribution)+"_rel2"]);
    testNode4->node_name = "rel4";

    

    EquiJoinOperatorSyscat* jOp1 = new EquiJoinOperatorSyscat(0, 0, &rel_stats_dict["rel0"][0], &rel_stats_dict["pareto_rel0"][0]);
    std::cout << "First join selectivity: " << jOp1->selectivity << endl;
    planNode* jNode1 = new planNode(jOp1, testNode1, testNode2, jOp1->selectivity);
    jNode1->node_name = "join_1";
    jNode1->set_previous(*testNode1, 1);
    jNode1->set_previous(*testNode2, 2);

    EquiJoinOperatorSyscat* jOp2 = new EquiJoinOperatorSyscat(1, 0, &rel_stats_dict["rel0"][1], &rel_stats_dict[std::string(distribution)+"_rel1"][0]);
    std::cout << "Second join selectivity: " << jOp2->selectivity << endl;
    planNode* jNode2 = new planNode(jOp2, testNode3, jNode1, jOp2->selectivity);
    jNode2->node_name = "join_2";
    jNode2->set_previous(*testNode3, 1);
    jNode2->set_previous(*jNode1, 2);


    EquiJoinOperatorSyscat* jOp3 = new EquiJoinOperatorSyscat(2, 0, &rel_stats_dict["rel0"][2], &rel_stats_dict[std::string(distribution)+"_rel2"][0]);
    std::cout << "Third join selectivity: " << jOp3->selectivity << endl;
    planNode* jNode3 = new planNode(jOp3, jNode2, testNode4, jOp3->selectivity);
    jNode3->node_name = "join_3";
    jNode3->set_previous(*jNode2, 1);
    jNode3->set_previous(*testNode4, 2);

    //Cost model output
    /*CostModel cm;
    float cost = 0;
    std::tuple<float,float> costModel_output = cm.get_cost(jNode3, cost, 1);
    float costModel_cost = std::get<0>(costModel_output);
    std::cout << "CostModel cost dp case plan 2: " << costModel_cost << endl;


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
    query_output->print_relation("Decrypted query output:");
    //std::vector<string> relnames = {"customer", "orders", "lineitem", "nation"};
    //decode_and_print_relation(*rels_dict["customer"], encoder, schema_dict, {"customer"});
    std::cout << "String Join query runtime dp case: " << duration_us << " micro_sec" << std::endl;*/

}

void q2_plan1(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict,std::map<string, std::vector<Stats>> rel_stats_dict){
    planNode *testNode1 = new planNode(rels_dict["rel0"]);
    testNode1->node_name = "rel1";
    

    planNode *testNode2 = new planNode(rels_dict[std::string(distribution)+"_rel0"]);
    testNode2->node_name = "rel2";
    
    
    planNode *testNode3 = new planNode(rels_dict[std::string(distribution)+"_rel1"]);
    testNode3->node_name = "rel3";
    

    planNode *testNode4 = new planNode(rels_dict[std::string(distribution)+"_rel2"]);
    testNode4->node_name = "rel4";

    FilterOperatorSyscat* fOp1 = new FilterOperatorSyscat(0, Integer(32, 4, PUBLIC), "eq", &rel_stats_dict[std::string(distribution)+"_rel0"][0]);
    std::cout << "First filter selectivity: " << fOp1->selectivity << endl;
    planNode* fNode1 = new planNode(fOp1, fOp1->selectivity);
    fNode1->node_name = "filter_1";
    fNode1->set_previous(*testNode2, 1);
    

    EquiJoinOperatorSyscat* jOp1 = new EquiJoinOperatorSyscat(0, 0, &rel_stats_dict["rel0"][0], &rel_stats_dict[std::string(distribution)+"_rel0"][0]);
    std::cout << "First join selectivity: " << jOp1->selectivity << endl;
    planNode* jNode1 = new planNode(jOp1, testNode1, fNode1, jOp1->selectivity);
    jNode1->node_name = "join_1";
    jNode1->set_previous(*testNode1, 1);
    jNode1->set_previous(*fNode1, 2);


    FilterOperatorSyscat* fOp2 = new FilterOperatorSyscat(0, Integer(32, 0, PUBLIC), "eq", &rel_stats_dict[std::string(distribution)+"_rel1"][0]);
    std::cout << "Second filter selectivity: " << fOp2->selectivity << endl;
    planNode* fNode2 = new planNode(fOp2, fOp2->selectivity);
    fNode2->node_name = "filter_2";
    fNode2->set_previous(*testNode3, 1);

    EquiJoinOperatorSyscat* jOp2 = new EquiJoinOperatorSyscat(1, 0, &rel_stats_dict["rel0"][1], &rel_stats_dict[std::string(distribution)+"_rel1"][0]);
    std::cout << "Second join selectivity: " << jOp2->selectivity << endl;
    planNode* jNode2 = new planNode(jOp2, fNode2, jNode1, jOp2->selectivity);
    jNode2->node_name = "join_2";
    jNode2->set_previous(*fNode2, 1);
    jNode2->set_previous(*jNode1, 2);


    EquiJoinOperatorSyscat* jOp3 = new EquiJoinOperatorSyscat(2, 0, &rel_stats_dict["rel0"][2], &rel_stats_dict[std::string(distribution)+"_rel2"][0]);
    std::cout << "Third join selectivity: " << jOp3->selectivity << endl;
    planNode* jNode3 = new planNode(jOp3, jNode2, testNode4, jOp3->selectivity);
    jNode3->node_name = "join_3";
    jNode3->set_previous(*jNode2, 1);
    jNode3->set_previous(*testNode4, 2);

}


void q3_plan1(std::map<string, SecureRelation*> rels_dict, GlobalStringEncoder encoder, std::map<string, std::vector<int>> schema_dict,std::map<string, std::vector<Stats>> rel_stats_dict){
    planNode *testNode1 = new planNode(rels_dict["rel0"]);
    testNode1->node_name = "rel1";
    

    planNode *testNode2 = new planNode(rels_dict[std::string(distribution)+"_rel0"]);
    testNode2->node_name = "rel2";
    
    
    planNode *testNode3 = new planNode(rels_dict[std::string(distribution)+"_rel1"]);
    testNode3->node_name = "rel3";
    

    planNode *testNode4 = new planNode(rels_dict[std::string(distribution)+"_rel2"]);
    testNode4->node_name = "rel4";

    FilterOperatorSyscat* fOp1 = new FilterOperatorSyscat(0, Integer(32, 4, PUBLIC), "eq", &rel_stats_dict["rel0"][0]);
    std::cout << "First filter selectivity: " << fOp1->selectivity << " Restricted domain size: " <<  rel_stats_dict["rel0"][0].restricted_domain.size() << endl;
    planNode* fNode1 = new planNode(fOp1, fOp1->selectivity);
    fNode1->node_name = "filter_1";
    fNode1->set_previous(*testNode1, 1);
    

    EquiJoinOperatorSyscat* jOp1 = new EquiJoinOperatorSyscat(0, 0, &rel_stats_dict["rel0"][0], &rel_stats_dict[std::string(distribution)+"_rel0"][0]);
    std::cout << "First join selectivity: " << jOp1->selectivity << endl;
    planNode* jNode1 = new planNode(jOp1, fNode1, testNode2, jOp1->selectivity);
    jNode1->node_name = "join_1";
    jNode1->set_previous(*fNode1, 1);
    jNode1->set_previous(*testNode2, 2);


    /*EquiJoinOperatorSyscat* jOp2 = new EquiJoinOperatorSyscat(1, 0, &rel_stats_dict["rel0"][1], &rel_stats_dict[std::string(distribution)+"_rel1"][0]);
    std::cout << "Second join selectivity: " << jOp2->selectivity << endl;
    planNode* jNode2 = new planNode(jOp2, jNode1, testNode3, jOp2->selectivity);
    jNode2->node_name = "join_2";
    jNode2->set_previous(*jNode1, 1);
    jNode2->set_previous(*testNode3, 2);


    EquiJoinOperatorSyscat* jOp3 = new EquiJoinOperatorSyscat(2, 0, &rel_stats_dict["rel0"][2], &rel_stats_dict[std::string(distribution)+"_rel2"][0]);
    std::cout << "Third join selectivity: " << jOp3->selectivity << endl;
    planNode* jNode3 = new planNode(jOp3, jNode2, testNode4, jOp3->selectivity);
    jNode3->node_name = "join_3";
    jNode3->set_previous(*jNode2, 1);
    jNode3->set_previous(*testNode4, 2);*/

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

    std::vector<std::string> tables = {
    "rel0",
    "pareto_rel0",
    std::string(distribution)+"_rel0",
    std::string(distribution)+"_rel1",
    std::string(distribution)+"_rel2",
    std::string(distribution)+"_rel3"
    };  

    std::vector<int> numcols_by_table = {
    3,
    5,
    5,
    5,
    5,
    5
    }; 

    // how many rows does Alice contribute
    std::vector<int> alice_rows = {
    10,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS
    };
    
    // how many rows does Bob contribute
    std::vector<int> bob_rows = {
    10,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS,
    NUM_OF_ROWS
    };


    //3. Get relations
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<Stats>> rel_stats_dict;
    std::map<string, std::vector<int>> schema_dict;
    std::map<string, int> numcols_dict;
    for(int i =0; i < 5; i++){
        string relname = tables[i];
        int numcols = numcols_by_table[i];
        numcols_dict[relname] = numcols;
        rels_dict[relname] = new SecureRelation(numcols, 0);
        rel_stats_dict[relname] = std::vector<Stats>(numcols);
        for(int j = 0; j < numcols; j++){
            rel_stats_dict[relname][j].domain = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19};
        }
        std::vector<int> schema;
        schema_dict[tables[i]] = schema;
    }


    GlobalStringEncoder encoder;
    get_public_string_encoding(encoder);
    get_relations(party, numcols_by_table, alice_rows, bob_rows, rels_dict, encoder, schema_dict);

    //get_noisy_relation_statistics(rels_dict, numcols_dict, party, rel_stats_dict);

    
    //std::map<string, std::vector<int>> example_schema_dict; example_schema_dict["lineitem"] = schema_dict["lineitem"];
    //decode_and_print_relation(*rels_dict["lineitem"], encoder, example_schema_dict, {"lineitem"});
    
    

    //7. run query

    // previous ops
    //std::cout << "Zipfian Oblivious run: " << endl;
    //zipfian_q1_plan1(rels_dict, encoder, schema_dict, rel_stats_dict);
    for(int i = 0; i < 1; i++){
        std::cout << "\nNoise addition iteration\n" << i << ": " << endl;
        get_noisy_relation_statistics(rels_dict, numcols_dict, party, rel_stats_dict);
        q3_plan1(rels_dict, encoder, schema_dict, rel_stats_dict);
        /* for(int j = 0; j < 20; j++){
            std::cout << "Rel0 " << rel_stats_dict["rel0"][0].domain[j] << " true count and noisy count in rel0: " << rel_stats_dict["rel0"][0].mcf_priv[j].reveal<int>() << ", " << rel_stats_dict["rel0"][0].mcf_noisy[j] << endl;
            //std::cout << "Pareto_Rel0 " << rel_stats_dict["pareto_rel0"][0].domain[j] << " true count and noisy count in zipfian_rel0: " << rel_stats_dict["pareto_rel0"][0].mcf_priv[j].reveal<int>() << ", " << rel_stats_dict["pareto_rel0"][0].mcf_noisy[j] << endl;
        } */
        std::cout << "\n____________________________________________________________________________________________________________________________________\n\n" << endl;
    }

    /*std::cout << "\nCopy "  << ": " << endl;
    auto start_time = std::chrono::high_resolution_clock::now();
    SecureRelation copy_rel = *rels_dict["customer"];
    std::cout << rels_dict["customer"]->flags.size() << endl;
    std::cout << copy_rel.flags.size() << endl;
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_filter_by_fixed_value = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Time taken to copy: " << duration_us << " microsec." << endl;*/
    /*std::cout << "\nMove " << ": " << endl;
    start_time = std::chrono::high_resolution_clock::now();
    SecureRelation copy_rel2 = std::move(*rels_dict["customer"]);
    std::cout << rels_dict["customer"]->flags.size() << endl;
    std::cout << copy_rel2.flags.size() << endl;
    end_time = std::chrono::high_resolution_clock::now();
    duration_filter_by_fixed_value = std::chrono::duration_cast<std::chrono::milliseconds>((end_time - start_time)).count();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    std::cout << "Time taken to move: " << duration_us << " microsec." << endl;*/
    
  
    io->flush();




    delete io;
    return 0;
}
