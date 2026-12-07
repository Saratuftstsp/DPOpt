// relation.hpp

#ifndef RELATION_HPP
#define RELATION_HPP

#include "emp-sh2pc/emp-sh2pc.h"
#include <vector>
#include <string>
#include <unordered_map>
#include <iostream>


class SecureRelation {
public:
    std::vector<string> col_names;
    std::vector<int> relevant_column_idxs;
    std::vector<int> col_types; // 0 means boolean, 1 means int, 2 means float and 3 means string
    std::vector<std::vector<int>> true_cols;
    std::vector<std::vector<emp::Integer>> columns;
    std::vector<emp::Integer> flags;
    //_________________________________________NEW FIELDS ADDED FOR DPOpt_________________________________________________
    bool print_flag = true;

    // Constructor to initialize the relation with specified column count and row count
    SecureRelation() : SecureRelation(0, 0) {} // Default constructor
    SecureRelation(int column_count, int row_count);
    
    
    //_____________________________________Other Constructors used by DPOpt________________________________________________
    // ✅ Copy constructor
    SecureRelation(const SecureRelation& other) = default;

    // ✅ Move constructor (THIS is the important one)
    SecureRelation(SecureRelation&& other) noexcept = default;

    // ✅ Copy assignment
    SecureRelation& operator=(const SecureRelation& other) = default;

    // ✅ Move assignment
    SecureRelation& operator=(SecureRelation&& other) noexcept = default;

    ~SecureRelation() = default;


    // Methods to sort the relation based on a given column index or the flag
    void sort_by_column(int column_index);
    void sort_by_flag();
    void sort_by_two_columns(int primary_column_index, int secondary_column_index);

    // Utility methods for bitonic sort
    void bitonic_sort(int low, int high, bool ascending, std::vector<emp::Integer>& key_column);
    void bitonic_merge(int low, int high, bool ascending, std::vector<emp::Integer>& key_column);
    void swap_rows(int i, int j, emp::Bit condition);

    // Goldreich's Bitonic Compaction methods:
    void sort_by_flag_goldreich();
    void goldreich_compaction(int low, int high);
    void goldreich_merge(int low, int mid, int high);

    // The compact function
    void compact(int K);

    // Utility function to print the relation's details
    void print_relation(const std::string& label);

    //_________________________________________________________________NEW HELPER FUNCTIONS ADDED FOR DPOpt___________________________________
    // Function to create column names
    void setColumnNames(const std::vector<std::string> &names);

    // Function to add row data from csv
    void addRow(const std::vector<std::string> &rowData,int alice_size);

    // Function to check requirement for padding before bitonic sort
    int req_pad_bitsort();
    // Function to add padding before bitonic sort
    void add_pad_bitsort(int num_pad);
    // Function to remove padding after bitonic sort
    void remove_pad_bitsort(int num_pad);
};

// Implementations

inline SecureRelation::SecureRelation(int column_count, int row_count) {
    true_cols.resize(column_count);
    columns.resize(column_count, std::vector<emp::Integer>(row_count, emp::Integer(32, 0, emp::PUBLIC)));
    flags.resize(row_count, emp::Integer(1, 1, emp::PUBLIC));
}

void SecureRelation::sort_by_column(int column_index) {
    if(column_index < 0 || column_index >= columns.size()) {
        std::cerr << "Error: Invalid column index!" << std::endl;
        return;
    }
    bitonic_sort(0, flags.size(), true, columns[column_index]);
}

void SecureRelation::sort_by_flag() {
    //this->print_relation("Before bitonic_sort: \n");
    //std::cout << "This is flags.size: " << flags.size() << endl;
    int pad_req_for_bitonicsort = req_pad_bitsort();
    //std::cout << "Required padding calculated: " <<  pad_req_for_bitonicsort << endl;
    if(pad_req_for_bitonicsort > 0){
        //std::cout << "Size before sort pad: " << flags.size() << endl;
        add_pad_bitsort(pad_req_for_bitonicsort);
        //std::cout << "Size after sort pad: " << flags.size() << endl;
    }
    bitonic_sort(0, flags.size(), true, flags);
    //std::cout << "Bitonic Sort executed successfully.\n";
    remove_pad_bitsort(pad_req_for_bitonicsort);
    //std::cout << "Flags and Column size after removing sort pad: " << flags.size() << ", " << columns[0].size() << endl;
}

void SecureRelation::bitonic_sort(int low, int high, bool ascending, std::vector<emp::Integer>& key_column) {
    if (high <= 1) return;

    int mid = high / 2;
    bitonic_sort(low, mid, true, key_column);
    bitonic_sort(low + mid, mid, false, key_column);
    bitonic_merge(low, high, ascending, key_column);
}

void SecureRelation::bitonic_merge(int low, int high, bool ascending, std::vector<emp::Integer>& key_column) {
    if (high <= 1) return;

    int mid = high / 2;
    for (int i = low; i < low + mid; i++) {
        emp::Bit condition = (key_column[i] > key_column[i+mid]) == ascending;
        swap_rows(i, i+mid, condition);
    }

    bitonic_merge(low, mid, ascending, key_column);
    bitonic_merge(low + mid, mid, ascending, key_column);
}

void SecureRelation::swap_rows(int i, int j, emp::Bit condition) {
    for (auto& column : columns) {
        emp::Integer temp = column[i];
        //if (print_flag == true){ std::cout << "Index " << i << " before swap: " << columns[0][i].reveal<int>() << "\n"; }
        column[i] = emp::If(condition, column[j], column[i]);
        column[j] = emp::If(condition, temp, column[j]);
        //if (print_flag == true){ std::cout << "Index " << i << " after swap: " << columns[0][i].reveal<int>() << "\n"; }
    }
    emp::Integer temp_flag = flags[i];
    //if (print_flag == true){ std::cout << "Index " << i << " flag before swap: " << flags[i].reveal<int>() << "\n"; }
    flags[i] = emp::If(condition, flags[j], flags[i]);
    flags[j] = emp::If(condition, temp_flag, flags[j]);
    //if (print_flag == true){ std::cout << "Index " << i << " flag before swap: " << flags[i].reveal<int>() << "\n"; }

}

// Implementation of the Goldreich's Bitonic Compaction methods:

void SecureRelation::sort_by_flag_goldreich() {
    goldreich_compaction(0, flags.size());
}

void SecureRelation::goldreich_compaction(int low, int high) {
    if (high - low <= 1) return; // Base case

    int mid = (low + high) / 2;
    goldreich_compaction(low, mid);  // Recursively compact left half
    goldreich_compaction(mid, high); // Recursively compact right half
    goldreich_merge(low, mid, high); // Merge the two compacted halves
}

void SecureRelation::goldreich_merge(int low, int mid, int high) {
    int i = mid - 1;
    int j = mid;

    // This process locates the end of the 1s in the left half (i) and the start of the 1s in the right half (j)
    while (i >= low && j < high) {
        emp::Bit condition = (flags[i] < flags[j]);
        swap_rows(i, j, condition);
        if (flags[i].reveal<int>() == 1) {
            i--;
        }
        if (flags[j].reveal<int>() == 1) {
            j++;
        }
    }
}

//sort on two columns
void SecureRelation::sort_by_two_columns(int primary_column_index, int secondary_column_index) {
    if(primary_column_index < 0 || primary_column_index >= columns.size() || 
       secondary_column_index < 0 || secondary_column_index >= columns.size()) {
        std::cerr << "Error: Invalid column index!" << std::endl;
        return;
    }
    sort_by_column(secondary_column_index);
    sort_by_column(primary_column_index);
}

// Compaction function
void SecureRelation::compact(int K) {
    // First, sort the relation by the flag.
    sort_by_flag();

    // Check if the relation has more than K rows. 
    if (columns[0].size() > K) {
        // Resize each column to have only K rows.
        for (auto& column : columns) {
            column.resize(K);
        }
        // Resize the flags vector to have only K entries.
        flags.resize(K);
    }
}

// Helper function 
void SecureRelation::print_relation(const std::string& label) {
    std::cout << label << "\n";
    int num_rows;
    if (relevant_column_idxs.empty()) { num_rows = columns[0].size(); relevant_column_idxs.resize(columns.size()); std::iota(relevant_column_idxs.begin(), relevant_column_idxs.end(), 0);}
    else { int first_non_empty_col_idx = relevant_column_idxs[0]; num_rows = columns[first_non_empty_col_idx].size();}
    for (size_t row = 0; row < num_rows; ++row) {
        for (int col : relevant_column_idxs) {
            std::cout << columns[col][row].reveal<int>() << "\t";
        }
        std::cout << "| Flag: " << flags[row].reveal<int>() << "\n";
    }
    std::cout << "\n";
}

//_________________________________________________________________NEW HELPER FUNCTIONS ADDED FOR DPOpt______________________________________________________________________________________________________________________________________________________________

// Saves the column names
void SecureRelation::setColumnNames(const std::vector<std::string> &names)
{
    col_names = names;
    columns.resize(names.size()); // One column per name
}

// Adds data from csv to relation
// Specify party
void SecureRelation::addRow(const std::vector<std::string> &rowData, int alice_size)
// void SecureRelation::addRow(const std::vector<std::string> &rowData, party ALICE)
{
    if (rowData.size() != columns.size())
    {
        
        std::cerr << "Error: rowData size doesn't match column count.\n";
        return;
    }

    Integer alice_integer;
    Integer bob_integer;
    int curr_row_idx = columns[0].size();
    //std::cout << "Curent number of columns: " << curr_size << endl;
    for (size_t i = 0; i < rowData.size(); i++)
        {
            int value = std::stoi(rowData[i]); // Assumes CSV contains integers
            
            if(curr_row_idx < alice_size){
                //if (curr_row_idx == alice_size) std::cout << "Row number: " << (curr_row_idx + 1) << ", and value " << value << "\n";
                alice_integer = Integer(32,value, ALICE);
                bob_integer = Integer(32,0,BOB);
            }else{
                //if (curr_row_idx == alice_size) std::cout << "Row number: " << (curr_row_idx + 1) << ", and value " << value << "\n";
                alice_integer = Integer(32,0,ALICE);
                bob_integer = Integer(32,value, BOB);;
            }
            
            columns[i].push_back(alice_integer + bob_integer);
            true_cols[i].push_back(value);
        }
    //manually create the emp Integers
    flags.push_back(emp::Integer(1, 0, ALICE) + emp::Integer(1, 1, BOB)); // Default flag = 1

}

int SecureRelation::req_pad_bitsort(){
    int curr_size = flags.size();
    int power_of_2 = 0;
    int padded_size = 1;
    while (padded_size < curr_size){
        power_of_2+= 1;
        padded_size = 1 << power_of_2; // computes 2^power_of_2
    }
    int sort_pad_required = padded_size - curr_size;
    return sort_pad_required;
}

void SecureRelation::add_pad_bitsort(int num_pad){
    for(int i = 0; i < num_pad; i++){
        for(int j = 0; j < columns.size(); j++){
            columns[j].push_back(Integer(32,-1,PUBLIC));
        }
        flags.push_back(Integer(1,0,PUBLIC));
    }
}

void SecureRelation::remove_pad_bitsort(int num_pad){
    int curr_size = flags.size();
    //std::cout << curr_size << ", " << num_pad << endl;
    for(int j = 0; j < columns.size(); j++){
        columns[j].resize(curr_size - num_pad);
    }
    flags.resize(curr_size - num_pad);
}

/*SecureRelation& SecureRelation::operator=(SecureRelation&& other) noexcept {
    if (this != &other) {
        // free current resources if necessary

        this->true_cols = other.true_cols;
        this->columns = std::move(other.columns);
        this->flags = std::move(other.flags);
        this->columnNames = std::move(other.columnNames);

        // leave other in a valid but empty state
        other.true_cols.clear();
        other.columns.clear();
        other.flags.clear();
        other.columnNames.clear();
    }
    return *this;
}*/




#endif // RELATION_HPP