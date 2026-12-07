#pragma once

#include "emp-sh2pc/emp-sh2pc.h"
#include "core/relation.hpp"
#include <iostream>
#include <string>
#include <chrono>

#include "core/op_scanner.hpp"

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
    "rel1"
    };  
    
    auto start_time = std::chrono::high_resolution_clock::now();
    string relname;
    for(int i = 0; i < NUM_TABLES; i++){
        relname = tpcds_tables[i];
        std::string fname = party==BOB ? "./test/" + relname +"_bob.csv": "./test/" + relname +"_alice.csv";  
        ScanOperator s = ScanOperator(fname, num_cols[i], alice_rows[i], bob_rows[i], encoder);
        s.delimiter = ',';
        s.alice_size = alice_rows[i];
        s.execute(*rels_dict[relname], relevant_columns[i], party); // get histogram also, non-emp
        schema_dict[relname] = rels_dict[relname]->col_types;
        rels_dict[relname]->print_relation("Testing Scanner: \n");
        
    }
   
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_scan = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    std::cout << "Time taken to scan relations: " << duration_scan << " ms" << std::endl;
}

int genMF(SecureRelation* rel, int col_idx, int party){
    // Sort encrypted GROUP BY key.
    emp::Integer alice_share(32,0,ALICE); emp::Integer bob_share(32,0,BOB);
    emp::Integer count = alice_share + bob_share;

    int n = rel->columns[0].size(); //number of rows
    std::vector<emp::Integer> group_counts;
    group_counts.reserve(n);
    std::vector<emp::Integer> column = rel->columns[col_idx];

    for (int i = 0; i < n; i++) {

        // --------------------------------------------------
        // Secretly determine whether this begins a new group
        // --------------------------------------------------

        emp::Bit is_new_group;

        if (i == 0) {
            is_new_group = emp::Bit(true, emp::PUBLIC);
        }
        else {
            is_new_group = !(column[i] == column[i - 1]);
        }

        // --------------------------------------------------
        // Secretly update running group count
        // --------------------------------------------------

        count = emp::If(
            is_new_group,
            emp::Integer(32, 1, emp::PUBLIC),
            count + emp::Integer(32, 1, emp::PUBLIC)
        );

        // --------------------------------------------------
        // Secretly determine whether this ends the group
        // --------------------------------------------------

        emp::Bit is_last;

        if (i == n - 1) {
            is_last = emp::Bit(true, emp::PUBLIC);
        }
        else {
            is_last = !(column[i] == column[i + 1]);
        }

        // --------------------------------------------------
        // Only group-ending tuples get the count.
        // Other tuples get dummy -1.
        // --------------------------------------------------

        emp::Integer group_count = emp::If(
            is_last,
            count,
            emp::Integer(32, -1, emp::PUBLIC)
        );

        group_counts.push_back(group_count);
    }
    emp::Integer max_count(32,0,PUBLIC);
    for(int i = 0; i < n; i ++){
        max_count = emp::If(
            (max_count<group_counts[i]),
            group_counts[i],
            max_count);
        //std::cout << group_counts[i].reveal<int>() << endl;
    }
    //std::cout << "Max count (expected = 6): " << max_count.reveal<int>() << endl;

    Integer noisyMF;
     if (party==BOB){ noisyMF = max_count + Integer(32, 2, BOB) + Integer(32,0,ALICE);} 
     else{noisyMF = max_count + Integer(32, 0, BOB) + Integer(32,1,ALICE);}
     
    return noisyMF.reveal<int>();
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
    "rel1"
    };  

    std::vector<int> tpcds_numcols = {
    4
    }; 

    // how many rows does Alice contribute
    std::vector<int> alice_rows = {
    7
    };
    
    // how many rows does Bob contribute
    std::vector<int> bob_rows = {
    7
    };
    
    std::map<string, SecureRelation*> rels_dict;
    std::map<string, std::vector<int>> schema_dict;
    rels_dict["rel1"] = new SecureRelation(4, 0);
    std::vector<int> schema;
    schema_dict["rel1"] = schema;


    GlobalStringEncoder encoder;
    get_relations(party, tpcds_numcols, alice_rows, bob_rows, rels_dict, encoder, schema_dict, {{0,1,2,3}});

    rels_dict["rel1"]->sort_by_column(3);
    rels_dict["rel1"]->print_relation("After sor: ");

    std::cout << "Noisy max frequency moment: " << genMF(rels_dict["rel1"], 3, party) << endl;
    
  
    io->flush();




    delete io;
    return 0;
}

