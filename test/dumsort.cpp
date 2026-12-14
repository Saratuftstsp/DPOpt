#pragma once

#include "emp-sh2pc/emp-sh2pc.h"
#include "core/relation.hpp"
#include <iostream>
#include <string>
#include <chrono>

#include "core/stats.hpp"
#include "core/op_scanner.hpp"
#include "core/global_string_encoder.hpp"

#include <map>
#include <unordered_set>

#include <tuple>

using namespace emp;

#define NUM_OF_ROWS 6




void get_relations(int party, std::vector<int> num_cols, std::vector<int> alice_rows, std::vector<int> bob_rows, std::map<string, SecureRelation*> &rels_dict, GlobalStringEncoder &encoder, std::map<string,std::vector<int>> &schema_dict){
    std::vector<std::string> tables = {"rel1"};  
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < 1; i++){
        relname = tables[i];
        std::string fname = party==BOB ? "test/"+relname +"_bob.csv": "test/" + relname +"_alice.csv";  
        ScanOperator s = ScanOperator(fname, num_cols[i], alice_rows[i], bob_rows[i], encoder);
        s.delimiter = ',';
        s.alice_size = alice_rows[i];
        s.execute(*rels_dict[relname], party); // get histogram also, non-emp
        //rels_dict[relname]->sort_by_column(2);
        //schema_dict[relname] = rels_dict[relname]->col_types;
        /*for(int j = 0; j < rels_dict[relname]->flags.size(); j++){
            rels_dict[relname]->flags[j] = rels_dict[relname]->columns[2][j];
        }*/
        rels_dict[relname]->print_relation("Testing scan: \n");
        rels_dict[relname]->sort_by_flag();
        //rels_dict[relname]->sort_by_column(2);
        rels_dict[relname]->print_relation("Testing scan and dum sort: \n");
        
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

    std::vector<std::string> tables = {"rel1"}; 

    std::vector<int> numcols = {3}; 

    // how many rows does Alice contribute
    std::vector<int> alice_rows = {NUM_OF_ROWS};
    
    // how many rows does Bob contribute
    std::vector<int> bob_rows = {NUM_OF_ROWS};


    //3. Get relations
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<Stats>> rel_stats_dict;
    std::map<string, std::vector<int>> schema_dict;
    std::map<string, int> numcols_dict;
    for(int i =0; i < 1; i++){
        string relname = tables[i];
        int numcols = 3;
        numcols_dict[relname] = numcols;
        rels_dict[relname] = new SecureRelation(numcols, 0);
        rel_stats_dict[relname] = std::vector<Stats>(numcols);
        std::vector<int> schema;
        schema_dict[tables[i]] = schema;
    }


    GlobalStringEncoder encoder; // this object helps deal with string data, no need to worry about it for now
    //get_public_string_encoding(encoder);
    get_relations(party, numcols, alice_rows, bob_rows, rels_dict, encoder, schema_dict);
    
    //load_domains(rel_stats_dict, tables);
    
    //decode_and_print_relation(*rels_dict["lineitem"], encoder, example_schema_dict, {"lineitem"});
    
    io->flush();

    delete io;
    return 0;
}
