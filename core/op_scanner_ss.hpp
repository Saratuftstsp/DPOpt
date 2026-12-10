#ifndef SCAN_SS_OPERATOR_HPP
#define SCAN_SS_OPERATOR_HPP

#include "relation.hpp"
#include <vector>
#include <unordered_set>
#include <iostream>
#include <string>
#include <fstream>
#include <sstream>
#include <bit>
#include <cstdint>
#include "_op_unary.hpp"
#include "global_string_encoder.hpp"

//#include <pqxx/pqxx>

//using namespace pqxx;
using namespace std;

enum class DataType{
    BOOLEAN,
    INT,
    FLOAT,
    STRING
};

class ScanSSOperator
{
public:
    // Store filename as a string, not pointer
    std::string csvFileName;
    int num_cols;
    int num_rows;
    GlobalStringEncoder encoder;
    char delimiter = '|';
    

    // Constructor takes string by const reference
    ScanSSOperator(const std::string &filename, int num_cols, int num_rows, GlobalStringEncoder &encoder): csvFileName(filename), num_cols(num_cols), num_rows(num_rows), encoder(encoder) {}

    void execute(SecureRelation &input, const int party)
    {
        operation(input, party);
    }

    std::vector<std::string> make_dummy_row(){
        std::vector<std::string> dummy_row;
        for(int i = 0; i < num_cols; i++){
            dummy_row.push_back("0");
        }
        return dummy_row;
    }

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

    std::vector<int> inferSchema(const std::string& line) {
        std::vector<int> schema;
        std::stringstream ss(line);
        std::string token;

        while (std::getline(ss, token, delimiter))
        {   //std::cout << token << "\n";
            DataType token_type = detectType(token);
            switch (token_type){
                case DataType::BOOLEAN:
                    ////std::cout << "BOOLEAN\n";
                    schema.push_back(0);
                    break;
                case DataType::INT:
                    ////std::cout << "INT\n";
                    schema.push_back(1);
                    break;
                case DataType::FLOAT:
                    ////std::cout << "FLOAT\n";
                    schema.push_back(2);
                    break;
                case DataType::STRING:
                    ////std::cout << "STRING\n";
                    schema.push_back(3);
                    break;
            }
            
        }
        return schema;
    }

    void get_schema(SecureRelation &combinedData){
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
            
        int num_rows_to_infer_types_from = 1;
        int i = 0;
        std::vector<int> schema;
        while (std::getline(file, line) && i < num_rows_to_infer_types_from){
            schema = inferSchema(line);
            i++;
        }
        combinedData.col_types = schema;

        file.close();

        if (combinedData.col_types.size() != num_cols) {
                std::cerr << "Schema mismatch: expected " << num_cols << " got "
              << combinedData.col_types.size() << std::endl;
                exit(1);
        }
    }


    double parseDouble(const std::string& token){
        size_t pos;
        double value = std::stod(token, &pos);

        if (pos != token.size())
            throw std::runtime_error("Invalid floating-point value: " + token);

        return value;
    }

    Integer doubleToInteger(double value, int party){
        uint64_t bits;
        std::memcpy(&bits, &value, sizeof(double));

        // reinterpret as signed for EMP constructor
        int64_t signed_bits = static_cast<int64_t>(bits);

        return Integer(64, signed_bits, party);
    }


    Integer convert_cell_to_int(std::string cell, int col_type, int party){
        int value = 0;
        switch (col_type){
            case 0:
                value = (std::stoi(cell) != 0);
                return Integer(1, value, party); // or whatever boolean logic
            case 1:
                //int conversion
                value = std::stoi(cell);
                return Integer(32,value,party);
            case 2:
                value = parseDouble(cell); // or your double encoding
                return doubleToInteger(value,party);
                //return Integer(32,0,party);
            case 3:
                //string conversion
                value = encoder.forward_[cell];
                return Integer(32, value, party);
        }

    }

    int convert_cell_to_int(std::string cell, int col_type){
        switch (col_type){
            case 0:
                return (std::stoi(cell) != 0);
            case 1:
                //int conversion
                return std::stoi(cell);
            case 2:
                 return parseDouble(cell); // or your double encoding
            case 3:
                //string conversion
                return encoder.forward_[cell];
            default:
            std::cout << "Invalid cell read. No datat type match." << endl;
        }

    }

protected:
    void operation(SecureRelation &combinedData, const int party) //add another parameter for the stats
    {  
        get_schema(combinedData);
        //std::cout << "check2" << endl;
        for (int i = 0; i < combinedData.col_types.size() ; i++){
            //std::cout << combinedData.col_types[i] << ", ";
        }//std::cout << endl;
        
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
 
        
         // 1. READ & ISOLATE
        std::vector<std::vector<std::string>> local_data;
        std::string line;
        
        int num_rows_to_read = num_rows; //alice_size == bob_size so this is okay
        int num_rows_read = 0;
        while (std::getline(file, line) && num_rows_read < num_rows_to_read)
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
        //std::cout << "check3" << endl;
        // Track how many actual rows were read from the CSV before we pad with dummies
        std::cout << "Number of rows read: " << num_rows_read << endl;
        

        for (int i = 0; i < num_rows; i++) {
            for (int col_idx = 0; col_idx < num_cols; col_idx++) {
                Integer alice_val, bob_val;
                //std::cout << combinedData.col_types[col_idx] << endl;
                int bit_width = (combinedData.col_types[col_idx] == 2) ? 64 : 32;
                int cell = convert_cell_to_int(local_data[i][col_idx], combinedData.col_types[col_idx]);
                if (party == ALICE) {
                    alice_val = Integer(bit_width, cell, ALICE);
                    bob_val = Integer(bit_width, 0, BOB);
                } else { // BOB
                    alice_val = Integer(bit_width, 0, ALICE);
                    bob_val = Integer(bit_width, cell, BOB);
                }
                
                Integer ss_val = alice_val + bob_val;
                combinedData.columns[col_idx].push_back(ss_val);
            }
            
            // --- NEW: Add the Row Flag ---
            combinedData.flags.push_back(emp::Integer(1, 1, ALICE) + emp::Integer(1, 0, BOB));
            
        } //std::cout << "check4" << endl;
    
    }

}


;


#endif // SCAN_SS_OPERATOR_HPP

