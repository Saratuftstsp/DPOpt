#pragma once

#include <iostream>
#include <string>
#include <fstream>
#include <sstream>
#include <bit>
#include <cstdint>
#include <fstream>
#include <string>
#include <unordered_map>
#include <vector>
#include <unordered_set>
#include <stdexcept>
#include "core/global_string_encoder.hpp"

using namespace std;

//#define NUM_OF_ROWS 10

enum class DataType{
    BOOLEAN,
    INT,
    FLOAT,
    STRING
};

class PreProc {
public:
    GlobalStringEncoder global_encoder;
    std::string encoded_filename = "tpcds_string_mapping.csv";
    char delimiter='|';
    int num_of_rows;

    std::vector<std::string> tpcds_tables;
    std::string qname;
    std::vector<std::vector<int>> relevant_columns_idxs;

    PreProc(int num_rows, std::vector<std::string> table_names, std::string query_name, std::vector<std::vector<int>> relevant_columns_idxs): num_of_rows(num_rows), tpcds_tables(table_names), qname(query_name), relevant_columns_idxs(relevant_columns_idxs){}

    DataType detectType(const std::string& token)
    {
        std::istringstream iss(token);

        int intVal;
        if (iss >> intVal && iss.eof())
            return DataType::INT;

        iss.clear();
        iss.str(token);

        double doubleVal;
        if (iss >> doubleVal && iss.eof())
            return DataType::FLOAT;

        return DataType::STRING;
    }

    void inferSchema(const std::string& line, std::vector<int> &schema) {
        std::stringstream ss(line);
        std::string token;

        while (std::getline(ss, token, delimiter))
        {   //std::cout << token << "\n";
            DataType token_type = detectType(token);
            switch (token_type){
                case DataType::BOOLEAN:
                    //std::cout << "BOOLEAN\n";
                    schema.push_back(0);
                    break;
                case DataType::INT:
                    //std::cout << "INT\n";
                    schema.push_back(1);
                    break;
                case DataType::FLOAT:
                    //std::cout << "FLOAT\n";
                    schema.push_back(2);
                    break;
                case DataType::STRING:
                    //std::cout << "STRING\n";
                    schema.push_back(3);
                    break;
            }
            
        }
    }

    void get_schema(string csvFileName, std::vector<int> &schema){
        if (csvFileName.empty())
        {
            std::cerr << "Error: CSV file name not provided.\n";
            return;
        }

        std::ifstream file(csvFileName);
        if (!file.is_open())
        {
            std::cerr << "Error: Failed to open CSV file: " << csvFileName << std::endl;
            return;
        }
        std::string line;
        
        //detect data types from first n rows
        // n = num_rows_to_infer_types_from
        int num_rows_to_infer_types_from = 1;
        int i = 0;
        while (std::getline(file, line) && i < num_rows_to_infer_types_from){
            //std::cout << line << std::endl;
            inferSchema(line, schema);
            i++;
        }

        file.close();

    }

    double parseDouble(const std::string& token){
        size_t pos;
        double value = std::stod(token, &pos);

        if (pos != token.size())
            throw std::runtime_error("Invalid floating-point value: " + token);

        return value;
    }

    void create_domain(std::vector<std::vector<std::string>> local_data, std::vector<int> &schema, std::vector<int> relevant_cols, std::vector<std::unordered_set<int>> &domains){
        for(int col : relevant_cols){

            for(int row = 0; row < local_data.size(); row++){

                std::string cell = local_data[row][col];
                int value = 0;

                switch(schema[col]){

                    case 0: // boolean
                        value = (std::stoi(cell) != 0);
                        break;

                    case 1: // int
                        value = std::stoi(cell);
                        break;

                    case 2: // double
                        value = parseDouble(cell);
                        break;

                    case 3: // string
                        value = global_encoder.forward_[cell];
                        break;
                }

                domains[col].insert(value);
            }
        }
    }

    void read_csv(string fname, std::vector<int> schema, std::vector<int> relevant_cols, std::vector<std::unordered_set<int>>& domains){
        //std::vector<std::unordered_set<int>> domains(schema.size());
        //2. Get the column values
        std::ifstream file(fname);
        if (!file.is_open())
        {
            std::cerr << "Error: Failed to open CSV file: " << fname << std::endl;
            return;
        }
        std::vector<std::vector<std::string>> local_data;
        std::string line;
        //int num_rows_to_read = 2; //alice_size == bob_size so this is okay
        int num_rows_read = 0;
        while (std::getline(file, line) && num_rows_read < num_of_rows)
        {   //std::cout << "Raw line: \n" << line << "\n";
            std::stringstream ss(line);
            std::string cell;
            std::vector<std::string> parsed_row;
            while (std::getline(ss, cell, delimiter))
            {  
                //std::cout << cell << "\n";
                parsed_row.push_back(cell);
            }
            local_data.push_back(parsed_row);
            num_rows_read+=1;
        }
        file.close();

        //3. For each column, if schema specifies type string, add to mapping
        std::cout << "Schema size: "; std::cout << schema.size() << std::endl;
        //std::cout << "Number of columns found: "; std::cout << local_data[0].size() << std::endl;
        //std::cout << "Number of rows found: "; std::cout << local_data.size() << std::endl;
        for(int i : relevant_cols){
            if (schema[i]==3){
                for(int j = 0; j < local_data.size(); j++){
                    std::string data = local_data[j][i];
                    uint32_t encoding = global_encoder.encode(data);
                }
            } std::cout << "Encoded column "; std::cout<< i << std::endl;
        }

        //4. Create domain: std::vector<unordered_set> domains
        create_domain(local_data, schema, relevant_cols, domains);
    }

    void save_mapping(){
        // write the mapping to another csv
        // std::ofstream creates the file if it doesn't exist by default.
        // std::ios::app ensures new data is added to the end.
        std::ofstream file(qname + "_" + encoded_filename);
        // std::ofstream file(encoded_filename, std::ios::app);
        // Check if the file was opened successfully
        if (!file) {
            std::cerr << "Error opening file: " << encoded_filename << std::endl;
            return;
        }
        for(int i = 0; i < global_encoder.reverse_.size(); i++){
            // Append the encoding to the file
            //std::cout << i;
            //std::cout << "," << global_encoder.reverse_[i] << std::endl;
            file << i;
            file << "|" << global_encoder.reverse_[i] << std::endl;
        }

        // Close the file stream
        file.close();
    }

    void save_domains(std::unordered_map<std::string, std::vector<std::unordered_set<int>>> relation_domains){
        // Write domain files
        for (int i = 0 ; i < tpcds_tables.size(); i++) {
            std::string relname = tpcds_tables[i];
            const std::vector<std::unordered_set<int>>& domains = relation_domains.at(relname);
            std::vector<int> relevant_cols = relevant_columns_idxs[i];

            for (int col : relevant_cols) {

                std::string outname = "./tpcds/domains/" + relname + "_col_" + std::to_string(col) + ".txt";

                std::ofstream outfile(outname);

                if (!outfile) {
                    std::cerr << "Error opening domain file: " << outname << std::endl;
                    continue;
                }

                for (const int& value : domains[col]) {
                    outfile << value << std::endl;
                }

                outfile.close();
            }
        }
    }

    void create_public_mapping_and_domains(){
        //for each table in tpch data
        //make the mapping and store it in the GlobalStringEncoder object
        std::unordered_map<std::string, std::vector<std::unordered_set<int>>> relation_domains;
        for(int i = 0; i < tpcds_tables.size(); i++){
            std::string relname = tpcds_tables[i];
            std::vector<int> relevant_cols = relevant_columns_idxs[i];
            std::string fname1 = "/Users/saraalam/tpcds_data/split2/" +relname +"_alice.dat";
            std::string fname2 = "/Users/saraalam/tpcds_data/split2/" + relname +"_bob.dat";
            //1. Get the schema
            std::vector<int> schema;
            get_schema(fname1, schema);
            //std::cout << schema.size() << std::endl;
            relation_domains[relname] = std::vector<std::unordered_set<int>>(schema.size());
            std::cout << "Relation name: " << relname << std::endl;
            read_csv(fname1, schema, relevant_cols, relation_domains[relname]);
            //std::cout << "check" << endl;
            read_csv(fname2, schema, relevant_cols, relation_domains[relname]);
        }
        save_mapping();
        save_domains(relation_domains);
        
    }

};