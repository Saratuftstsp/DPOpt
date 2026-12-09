// equijoin.hpp

#ifndef EQUIJOIN_SYSCAT_OPERATOR_HPP
#define EQUIJOIN_SYSCAT_OPERATOR_HPP

#include "core/_op_binary.hpp"
#include <vector>
#include <iostream>
#include <map>
#include <algorithm>
#include "core/stats.hpp"

using namespace std;


class EquiJoinOperatorSyscat : public BinaryOperator {
public:
    int column_index1;  // The join column index for the first relation
    int column_index2;  // The join column index for the second relation
    float selectivity = 1;
    float true_sel = 1;
    int mf1 = 1;
    int mf2 = 1;
    int card1 = 1;
    int card2 = 1;
    int spec_card_est = 0;
    Stats* stats1 = nullptr;
    Stats* stats2 = nullptr;

    EquiJoinOperatorSyscat(int col_idx1, int col_idx2);

    // Construction changed to also take in a Statistics object pointer
    EquiJoinOperatorSyscat(int col_idx1, int col_idx2, Stats* statistics1, Stats* statistics2);

    void get_stat();

    void set_stats(Stats* stats1, Stats* stats2);

    
protected:
    SecureRelation operation(const SecureRelation& rel1, const SecureRelation& rel2) override;

    

    void prune(SecureRelation* rel);


};

// Definitions
EquiJoinOperatorSyscat::EquiJoinOperatorSyscat(int col_idx1, int col_idx2): column_index1(col_idx1), column_index2(col_idx2){}
//EquiJoinOperatorSyscat::EquiJoinOperatorSyscat(int col_idx1, int col_idx2, Stats* statistics1, Stats* statistics2) 
    //: column_index1(col_idx1), column_index2(col_idx2), stats1(statistics1), stats2(statistics2) { if (stats1!=nullptr && stats2!=nullptr) {this-> get_stat();}}

SecureRelation EquiJoinOperatorSyscat::operation(const SecureRelation& rel1, const SecureRelation& rel2) {
    int result_rows = rel1.columns[0].size() * rel2.columns[0].size();
    int result_cols = rel1.columns.size() + rel2.columns.size();

    SecureRelation result(result_cols, result_rows);

    for (int i = 0; i < rel1.columns[0].size(); i++) {
        for (int j = 0; j < rel2.columns[0].size(); j++) {
            int result_row_index = i * rel2.columns[0].size() + j;
            
            // Copy the columns from the first relation
            for (int k = 0; k < rel1.columns.size(); k++) {
                result.columns[k][result_row_index] = rel1.columns[k][i];
            }

            // Copy the columns from the second relation
            for (int k = 0; k < rel2.columns.size(); k++) {
                result.columns[rel1.columns.size() + k][result_row_index] = rel2.columns[k][j];
            }

            // Set the join flag. 1 if the join condition is satisfied, 0 otherwise.
            emp::Bit join_condition = (rel1.columns[column_index1][i] == rel2.columns[column_index2][j]) 
                                      & (rel1.flags[i] == emp::Integer(1, 1, PUBLIC)) 
                                      & (rel2.flags[j] == emp::Integer(1, 1, PUBLIC));
                                      
            result.flags[result_row_index] = emp::If(join_condition, emp::Integer(1, 1, PUBLIC), emp::Integer(1, 0, PUBLIC));
            //result.flags[result_row_index] = emp::Integer(1, 0, PUBLIC);
        }
    }
    if (spec_card_est>0 || mf1>1 || mf2>1) {this->prune(&result);}
    return result;
}

/*void EquiJoinOperatorSyscat::get_stat(){
    // 1. Check if n_distinct1 and n_distinct2 are different from the cardinalities of rel1 and rel2
    int n_dist1 = stats1->domain.size();
    int num_rows1 = stats1->num_rows;
    int n_dist2 = stats2->domain.size();
    int num_rows2 = stats2->num_rows;

    if ((stats1->is_pk==1) && (stats2->is_pk==1)){ 
        std::cout << "Case: PK-PK join.\n";
        selectivity = std::min(num_rows1, num_rows2) / ((num_rows1) * (num_rows2));
        return;
    }

    auto mcv1 = stats1->domain;
    auto mcf1 = stats1->mcf_noisy;
    auto mcf_true1 = stats1->mcf_true;
    if (stats1->is_filtered){ 
        mcv1 = stats1->restricted_domain;
        mcf1 = stats1->restricted_mcf_noisy;
        mcf_true1 = stats1->restricted_mcf_true;
    }
    auto mcv2 = stats2->domain;
    auto mcf2 = stats2->mcf_noisy;
    auto mcf_true2 = stats2->mcf_true;
    if (stats2->is_filtered){ 
        mcv2 = stats2->restricted_domain;
        mcf2 = stats2->restricted_mcf_noisy;
        mcf_true2 = stats2->restricted_mcf_true;
    }

    //2. If the n_distincts are significantly lower than cardinalities, 
    // then go through and find fraction of cross product 
    // for each distinct value and add it to selectivity
    //if ((n_dist1 < 0.5*num_rows1) || (n_dist2 < 0.5*num_rows2)){
    if ((stats1->is_pk==0) || (stats2->is_pk==0)){
        // sample "enough" times to get bar chart / histogram. ---> look up "sample complexity" (look in the probability Alice book)
        // for now, get the exact bar-chart/histogram
        std::cout << "Case: PK-FK or FK-FK or nonkey-non-key join.\n";
        float new_selectivity_num_rows = 0;
        
        auto rel1_num_common_vals = mcv1.size();
        auto rel2_num_common_vals = mcv2.size();
        auto rel1_total_rows_counted = 0;
        auto rel2_total_rows_counted = 0;
        
        //3. Combine the two histograms to find the total selectivity as a fraction of the cross product cardinality
        int num_buckets = 0;
        int true_row_count = 0;
       
        int noise_product_sum = 0;
        for(int i = 0; i < rel1_num_common_vals; i++){
            auto key = stats1->domain[i];
            auto idx = find(mcv2.begin(), mcv2.end(), key);
            if (idx != mcv2.end()){
                rel1_total_rows_counted += mcf1.at(i);
                //std::cout << rel1_total_rows_counted << ", ";
                rel2_total_rows_counted += mcf2.at(idx - mcv2.begin());
                //std::cout << rel2_total_rows_counted << "\n";
                new_selectivity_num_rows += mcf1.at(i) * mcf2.at(idx - mcv2.begin());
                true_row_count += mcf_true1.at(i) * mcf_true2.at(idx - mcv2.begin());
                //std::cout << "True row count after itr " << i << ": " << true_row_count  << endl;
                num_buckets += 1;
                noise_product_sum = noise_product_sum + ( stats1->noise_vals[i] * stats2->noise_vals.at(idx - mcv2.begin()) ).reveal<int>();
            }
        }
        //float new_selectivity = new_selectivity_num_rows/((num_rows1 + (num_buckets * stats1->avg_noise)) * (num_rows2 + (num_buckets * stats2->avg_noise) ));
        float new_selectivity = (new_selectivity_num_rows - noise_product_sum/1000000)/((num_rows1) * (num_rows2) + noise_product_sum/1000000 );
        float new_selectivity_without_correction = new_selectivity_num_rows/((num_rows1) * (num_rows2));
        std::cout << "\nNew selectivity computed after correcting for noise product: " << new_selectivity << "\n";
        std::cout << "New selectivity computed WITHOUT correcting for noise product: " << new_selectivity_without_correction << "\n";
        std::cout << "True row count: " << true_row_count << "\n";
        float true_sel = true_row_count*(1.0)/ (num_rows1 * num_rows2);
        std::cout << "True selectivity: " << true_sel << "\n";
        if (new_selectivity_without_correction < 1){
            selectivity = new_selectivity_without_correction;
        }
    }
}*/

void EquiJoinOperatorSyscat::prune(SecureRelation* rel){
    auto start_time = std::chrono::high_resolution_clock::now();
    rel->sort_by_flag();
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    //std::cout << "Sort time for individual operator "<< duration_us << " micro_sec" << std::endl;

    start_time = std::chrono::high_resolution_clock::now();
    int card_est = spec_card_est; //assume this is run using special
    if(spec_card_est == 0){ //case where this is run using DPOpt
        // Estimate the cardinality using the technique from "Simplicity Done Right"
        float num_unique = min(float(card1)/mf1, float(card2)/mf2); //to keep the fractional part of card/mf convert card to a float
        card_est = ceil(num_unique * mf1 * mf2);
    }
    std::cout << "Cardinality estimate: " << card_est << endl;

    int num_rows = rel->flags.size();
    int num_cols = rel->columns.size();

    if ((card_est > 0) && (card_est < num_rows)){ // this ensures noisy selectivity of more than 1 is not considered
        for(int j = 0; j < num_cols; j++){
            rel->columns[j].resize(card_est);
        }
        rel->flags.resize(card_est);
    }
    end_time = std::chrono::high_resolution_clock::now();
    duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    //std::cout << "Prune time for individual operator "<< duration_us << " ms" << std::endl;
}

/*void EquiJoinOperatorSyscat::set_stats(Stats* s1, Stats* s2){
    stats1 = s1;
    stats2 = s2;
}*/


#endif // EQUIJOIN_HPP
