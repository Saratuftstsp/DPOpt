
#pragma once

#include "emp-sh2pc/emp-sh2pc.h"
#include <iostream>
#include <fstream>
#include <string>

class JointNoiseGenerator{
public:
    int party = 0;
    int num_bits_random = 10;
    int num_bits_noise = 8;

    // Dwork scale parameter.
    // epsilon = 1 / R.
    int R = 10;

    double epsilon = 1.0 / static_cast<double>(R);

    // Delta used for the clipping step.
    double delta_2 = 5 * 1e-5;

    JointNoiseGenerator(int party):party(party){};

    std::vector<emp::Bit> gen_rand_secret_bits(int party, int num_bits);
    std::vector<int> get_rand_bits(int num_bits);
    std::vector<int> probability_to_bits(double p, int num_bits);
    emp::Bit distributed_bernoulli(const std::vector<emp::Bit>& random_bits, const std::vector<int>& p_bits);
    emp::Integer vectorToInteger(const std::vector<emp::Bit>& bit_vector);
    Integer get_32_bit_noise(std::vector<emp::Bit> noise_bits, int num_bits_noise);
};

// Helper function to convert std::vector<emp::Bit> to emp::Integer
emp::Integer JointNoiseGenerator::vectorToInteger(const std::vector<emp::Bit>& bit_vector) {
    int bit_len = static_cast<int>(bit_vector.size());

    emp::Integer result(bit_len, 0, emp::PUBLIC);

    // bit_vector[0] is the Least Significant Bit (LSB)
    for (int i = 0; i < bit_len; ++i) {
        emp::Integer mask(bit_len, 1, emp::PUBLIC);
        mask = mask << i;

        result = If(bit_vector[i], result | mask, result);
    }

    return result;
}

std::vector<int> JointNoiseGenerator::probability_to_bits(double p, int num_bits) {
    // Gives a deterministic binary representation of probability p.
    std::vector<int> p_bits;

    for (int i = 0; i < num_bits; ++i) {
        p *= 2.0;

        if (p >= 1.0) {
            p_bits.push_back(1);
            p -= 1.0;
        }
        else {
            p_bits.push_back(0);
        }
    }

    return p_bits;
}

emp::Bit JointNoiseGenerator::distributed_bernoulli(const std::vector<emp::Bit>& random_bits, const std::vector<int>& p_bits) {
    emp::Bit result(0, emp::PUBLIC);
    emp::Bit finished(0, emp::PUBLIC);

    for (size_t i = 0; i < p_bits.size(); ++i) {

        emp::Bit r = random_bits[i];
        emp::Bit p_bit(p_bits[i], emp::PUBLIC);

        emp::Bit different = r ^ p_bit;
        emp::Bit use_this = (!finished) & different;

        result = emp::If(use_this, !r, result);
        finished = finished | different;
    }

    return result;
}

std::vector<int> JointNoiseGenerator::get_rand_bits(int num_bits) {

    std::random_device rd;
    std::mt19937 gen(rd());
    std::bernoulli_distribution dist(0.5);

    std::vector<int> rand_bits;

    for (int i = 0; i < num_bits; i++) {
        int random_bit = dist(gen);
        rand_bits.push_back(random_bit);
    }

    return rand_bits;
}

std::vector<emp::Bit> JointNoiseGenerator::gen_rand_secret_bits(int party, int num_bits) {

    std::vector<int> alice_bits(num_bits);
    std::vector<int> bob_bits(num_bits);

    if (party == ALICE) {
        alice_bits = get_rand_bits(num_bits);
    }
    else {
        bob_bits = get_rand_bits(num_bits);
    }

    std::vector<emp::Bit> random_bits;

    for (int i = 0; i < num_bits; i++) {

        emp::Bit a(alice_bits[i], ALICE);
        emp::Bit b(bob_bits[i], BOB);

        random_bits.push_back(a ^ b);
    }

    return random_bits;
}

Integer JointNoiseGenerator::get_32_bit_noise(std::vector<emp::Bit> noise_bits, int num_bits_noise){
    const int arithmetic_bits = 32;

    // Reconstruct the secret magnitude at 32-bit width.
    Integer magnitude(arithmetic_bits, 0, emp::PUBLIC);

    for (int i = 0; i < num_bits_noise; ++i) {
        Integer mask(arithmetic_bits, 1, emp::PUBLIC);
        mask = mask << i;

        magnitude = If(
            noise_bits[i],
            magnitude | mask,
            magnitude
        );
    }
    return magnitude;
}

int main(int argc, char** argv) {

    // ------------------------------------------------------------
    // 1. Set up EMP
    // ------------------------------------------------------------

    int port, party;
    parse_party_and_port(argv, &party, &port);

    NetIO* io =
        new NetIO(party == ALICE ? nullptr : "127.0.0.1", port);

    setup_semi_honest(io, party);


    // ------------------------------------------------------------
    // 2. Parameters
    // ------------------------------------------------------------

    int num_bits_random = 10;
    int num_bits_noise = 8;

    // Dwork scale parameter.
    // epsilon = 1 / R.
    int R = 10;

    double epsilon = 1.0 / static_cast<double>(R);

    // Delta used for the clipping step.
    double delta_2 = 5 * 1e-5;


    // ------------------------------------------------------------
    // 3. Generate the nonnegative Dwork noise magnitude
    //
    //    ell = sum_i 2^i B_i
    //
    //    where
    //
    //    Pr[B_i = 1] = 1 / (1 + exp(2^i / R)).
    // ------------------------------------------------------------

    std::vector<emp::Bit> noise_bits;

    for (int i = 0; i < num_bits_noise; i++) {

        double p =
            1.0 /
            (1.0 + std::exp(std::pow(2.0, i) / R));

        // Public binary approximation of p.
        std::vector<int> p_bits =
            probability_to_bits(p, num_bits_random);

        // Secret random bits generated jointly by Alice and Bob.
        std::vector<emp::Bit> random_bits =
            gen_rand_secret_bits(party, num_bits_random);

        // Secret Bernoulli(p) bit.
        emp::Bit result =
            distributed_bernoulli(random_bits, p_bits);

        noise_bits.push_back(result);
    }


    // ------------------------------------------------------------
    // 4. Convert the magnitude bits to an EMP Integer
    // ------------------------------------------------------------

    Integer noise_val = vectorToInteger(noise_bits);
    const int arithmetic_bits = 32;
    Integer magnitude = get_32_bit_noise(noise_bits, num_bits_noise);



    // ------------------------------------------------------------
    // 5. Generate a secret random sign
    //
    //    Dwork's construction returns either +ell or -ell.
    //
    //    The sign bit is secret, so neither party learns the
    //    sign before the final value is revealed.
    // ------------------------------------------------------------

    std::vector<emp::Bit> sign_bits =
        gen_rand_secret_bits(party, 1);

    emp::Bit sign_bit = sign_bits[0];

    // sign_bit == 0 : +noise_val
    // sign_bit == 1 : -noise_val
    //
    // The conditional selection is performed obliviously.
    Integer signed_noise =If(sign_bit, -magnitude, magnitude);


    // ------------------------------------------------------------
    // 6. Compute the shift mu from delta_2
    //
    //    For integer-valued noise, requiring
    //
    //    Pr[X + mu < 0] <= delta_2
    //
    //    gives
    //
    //    mu >= 1 - (1/epsilon)
    //              log(delta_2 (exp(epsilon) + 1)).
    //
    //    We round upward because mu must be an integer.
    // ------------------------------------------------------------

    double mu_bound =
        - (1.0 / epsilon)
          * std::log(
                delta_2 * (std::exp(epsilon) + 1.0)
            );

    int mu =
        static_cast<int>(std::ceil(mu_bound));

    // Shift and clip, keeping every operand 32-bit.
    Integer mu_int(arithmetic_bits, mu, emp::PUBLIC);


    // ------------------------------------------------------------
    // 7. Shift the signed noise
    // ------------------------------------------------------------

    Integer shifted_noise = signed_noise + mu_int;



    // ------------------------------------------------------------
    // 8. Clip at zero to obtain one-sided noise
    //
    //    Z = max(0, X + mu)
    //
    //    The comparison is secret and therefore the clipping
    //    decision is not revealed to either party.
    // ------------------------------------------------------------

    Integer zero(noise_bits.size(), 0,emp::PUBLIC);

    Integer one_sided_noise =If(shifted_noise < zero, zero, shifted_noise);


    // ------------------------------------------------------------
    // 9. Compute delta_1
    //
    //    Dwork's finite-randomness approximation gives an error
    //    bounded by approximately
    //
    //        delta_1 <= k * 2^(-d)
    //
    //    where
    //
    //        k = number of bits used for the noise value
    //        d = number of random bits used per Bernoulli trial.
    // ------------------------------------------------------------

    double delta_1 =
        static_cast<double>(num_bits_noise)
        * std::pow(2.0, -num_bits_random);


    // ------------------------------------------------------------
    // 10. Reveal the generated noise for testing
    // ------------------------------------------------------------

    /*std::cout
        << "Noise magnitude: "
        << noise_val.reveal<int>()
        << std::endl;

    std::cout
        << "Signed noise: "
        << signed_noise.reveal<int>()
        << std::endl;*/

    std::cout
        << "Shift mu: "
        << mu
        << std::endl;

    /*std::cout
        << "One-sided noise: "
        << one_sided_noise.reveal<int>()
        << std::endl;*/

    std::cout<< one_sided_noise.reveal<int>()<< std::endl;


    // ------------------------------------------------------------
    // 11. Privacy parameters
    // ------------------------------------------------------------

    std::cout
        << "epsilon = "
        << epsilon
        << std::endl;

    /*std::cout
        << "delta_1 = "
        << delta_1
        << std::endl;

    std::cout
        << "delta_2 = "
        << delta_2
        << std::endl;

    std::cout
        << "delta_total <= "
        << delta_1 + delta_2
        << std::endl;*/


    io->flush();

    delete io;

    return 0;
}
