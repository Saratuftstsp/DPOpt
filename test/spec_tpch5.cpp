#include <algorithm>
#include <cmath>
#include <iostream>
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <tuple>
#include <initializer_list>
using namespace std;

// =============================
// Data Structures
// =============================
struct Synopsis {
    // Ground truth histogram (useful for debugging/evaluation)
    unordered_map<int, double> hist_true;

    // Consistently-overestimating histogram
    unordered_map<int, double> hist_upper;

    // Consistently-underestimating histogram
    unordered_map<int, double> hist_lower;

    // Max-frequency moments
    unordered_map<int, double> max_moment;

    // Bucket metadata
    unordered_map<int, int> bucket_sizes;
    unordered_map<int, int> value_to_bucket;

    double total_count = 0;
};

// =============================
// Laplace Noise
// =============================

double laplace_mu_plus(double epsilon, double delta)
{
    return 1.0
         - (1.0 / epsilon)
           * log(delta * (exp(epsilon) + 1.0));
}

double laplace_mu_minus(double epsilon, double delta)
{
    return (1.0 / epsilon)
           * log(delta * (exp(epsilon) + 1.0))
         - 1.0;
}

double laplace_shifted(double epsilon, double mu, double delta = 1e-6, bool upper = true, double sensitivity = 1.0){
    static random_device rd;
    static mt19937 gen(rd());

    uniform_real_distribution<> dis(-0.5, 0.5);

    double u = dis(gen);

    double scale = sensitivity / epsilon;

    double sign = (u < 0.0) ? -1.0 : 1.0;

    return mu
         - scale * sign * log(1.0 - 2.0 * abs(u));
}

double lap_plus(double epsilon, double delta = 1e-6){
    double mu = laplace_mu_plus(epsilon, delta);
    return max(
        0.0,
        laplace_shifted(epsilon, mu, delta, true)
    );
}

double lap_minus(double epsilon, double delta = 1e-6){
    double mu = laplace_mu_minus(epsilon, delta);
    return min(
        0.0,
        laplace_shifted(epsilon, mu, delta, false)
    );
}

double laplace_noise(double epsilon,double sensitivity = 1.0){
    static random_device rd;
    static mt19937 gen(rd());

    uniform_real_distribution<> dis(-0.5, 0.5);

    double u = dis(gen);

    double scale = sensitivity / epsilon;

    double sign = (u < 0) ? -1.0 : 1.0;

    return -scale * sign * log(1.0 - 2.0 * abs(u));
}


// =============================
// 1) Equi-depth Bucketization
// =============================
void equi_depth_bucketize(
    const vector<int>& col,
    int num_buckets,
    unordered_map<int,int>& value_to_bucket,
    unordered_map<int,int>& bucket_sizes
) {
    vector<int> sorted = col;
    sort(sorted.begin(), sorted.end());

    int n = sorted.size();

    unordered_map<int, unordered_set<int>> bucket_distincts;

    for (int i = 0; i < n; i++) {
        int bucket = (i * num_buckets) / n;
        int val = sorted[i];

        value_to_bucket[val] = bucket;
        bucket_distincts[bucket].insert(val);
    }

    for (auto& [b, s] : bucket_distincts) {
        bucket_sizes[b] = s.size();
    }
}

// =============================
// 2) Histogram
// =============================
unordered_map<int,double> compute_histogram(const vector<int>& col, const unordered_map<int,int>& value_to_bucket) {
    unordered_map<int,double> hist;

    for (int v : col) {
        int b = value_to_bucket.at(v);
        hist[b] += 1.0;
    }

    return hist;
}

// =============================
// 3) Max Frequency Moment
// =============================
unordered_map<int,double>
compute_max_moment(
    const vector<int>& col,
    const unordered_map<int,int>& value_to_bucket
) {
    unordered_map<int, unordered_map<int,int>> freq;
    unordered_map<int,double> max_moment;

    for (int v : col) {
        int b = value_to_bucket.at(v);
        freq[b][v]++;
    }

    for (auto& [b, inner] : freq) {
        int mx = 0;
        for (auto& [val, cnt] : inner) {
            mx = max(mx, cnt);
        }
        max_moment[b] = mx;
    }

    return max_moment;
}

// =============================
// 4) Add DP Noise
// =============================
void add_dp_noise(Synopsis& syn,double eps_hist,double eps_max) {
    double scale_h = 1.0 / eps_hist;
    double scale_m = 1.0 / eps_max;

    syn.hist_upper.clear();
    syn.hist_lower.clear();

    // Create upper/lower histograms
    for (const auto& [bucket, true_count] : syn.hist_true) {

        // Upper bound histogram
        syn.hist_upper[bucket]= true_count + lap_plus(eps_hist);


        // Lower bound histogram
        syn.hist_lower[bucket]= true_count + lap_minus(eps_hist);
    }


    for (auto& [b, v] : syn.max_moment) {
        v += laplace_noise(scale_m);
        if (v < 0) v = 0;
    }
}

// =============================
// 5) Full Synopsis Creation
// =============================
Synopsis create_synopsis(
    const vector<int>& col,
    int num_buckets,
    double eps_hist,
    double eps_max
) {
    Synopsis syn;

    syn.total_count = col.size();

    equi_depth_bucketize(col, num_buckets,
                         syn.value_to_bucket,
                         syn.bucket_sizes);

    syn.hist_true = compute_histogram(col, syn.value_to_bucket);

    syn.max_moment = compute_max_moment(col, syn.value_to_bucket);

    add_dp_noise(syn, eps_hist, eps_max);

    return syn;
}

// =============================
// 6) Filter Selectivity (Section 6 style)
// =============================
double estimate_filter_selectivity(
    const Synopsis& syn,
    const unordered_set<int>& predicate_values
) {
    unordered_map<int,int> overlap;

    for (int v : predicate_values) {
        if (syn.value_to_bucket.count(v)) {
            overlap[syn.value_to_bucket.at(v)]++;
        }
    }

    double result = 0.0;

    for (auto& [b, k] : overlap) {
        if (!syn.hist_true.count(b)) continue;

        double h = syn.hist_true.at(b);
        double m = syn.max_moment.count(b) ? syn.max_moment.at(b) : 0.0;
        int total_vals = syn.bucket_sizes.at(b);

        double frac = (double)k / total_vals;

        double uniform_est = h * frac;
        double skew_est = m * k;

        // Section 6 is upper-bound oriented → use min
        double contribution = min(uniform_est, skew_est);

        result += contribution;
    }

    return result / syn.total_count;
}

// =============================
// 7) Join Selectivity (Section 6)
// =============================
double estimate_join_selectivity(
    const Synopsis& R,
    const Synopsis& S
) {
    double join_size = 0.0;

    for (auto& [b, hR] : R.hist_true) {
        if (!S.hist_true.count(b)) continue;

        double hS = S.hist_true.at(b);

        double mR = R.max_moment.count(b) ? R.max_moment.at(b) : 0.0;
        double mS = S.max_moment.count(b) ? S.max_moment.at(b) : 0.0;

        double term1 = hR * hS;
        double term2 = mR * hS;
        double term3 = mS * hR;

        double join_k = min({term1, term2, term3});

        join_size += join_k;
    }

    return join_size / (R.total_count * S.total_count);
}

// =============================
// 8) Placeholder for planning
// =============================
void run_query_with_manual_plan() {
    /*
        TODO:
        1. Build synopses for relevant attributes
        2. Use:
           - estimate_filter_selectivity
           - estimate_join_selectivity
        3. Choose join order manually
        4. Execute plan
    */
}

// =============================
// 9) main (empty)
// =============================
int main() {
    return 0;
}