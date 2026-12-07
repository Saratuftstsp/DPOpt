// relation.hpp

#ifndef PUBREL_HPP
#define PUBREL_HPP


#include <vector>
#include <string>
#include <iostream>


class PublicRelation {
public:
    std::vector<std::string> col_names;
    std::vector<int> col_types; // 0 means boolean, 1 means int, 2 means float and 3 means string
    std::vector<std::vector<int>> true_cols;
   

    //_________________________________________NEW FIELDS ADDED FOR DPOpt_________________________________________________
    std::vector<std::string> columnNames;

    // Constructor to initialize the relation with specified column count and row count
    PublicRelation() : PublicRelation(0, 0) {} // Default constructor
    PublicRelation(int column_count, int row_count);
    
    //_________________________________________________________________NEW HELPER FUNCTIONS ADDED FOR DPOpt___________________________________
    // Function to create column names
    //void setColumnNames(const std::vector<std::string> &names);

    // Function to add row data from csv
    //void addRow(const std::vector<std::string> &rowData,int alice_size);
};

// Implementations

inline PublicRelation::PublicRelation(int column_count, int row_count) {
    true_cols.resize(column_count);
}



#endif // PUBREL_HPP