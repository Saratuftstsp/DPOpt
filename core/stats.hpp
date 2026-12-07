#pragma once

#include <unordered_set>
struct Stats{
    int datatype;
    int column_index; //the index of the column for which these statistics are collected
    int num_rows;
    std::vector<int> domain;
    std::vector<float> mcv;
    std::vector<float> mcf;
    int ndistinct = 0;
    bool diffp = 0;
    int avg_noise;
    std::vector<Integer> noise_vals;

    //Integer n_distinct_priv;
    std::vector<Integer> mcf_priv;
    std::vector<int> mcf_true;
    std::vector<int> mcf_noisy;

    //schema information
    int is_pk = 0;
    int is_filtered = 0;
    std::vector<int> restricted_domain = {};
    std::vector<int> restricted_mcf_noisy = {};
    std::vector<int> restricted_mcf_true = {};
};