

#include "emp-sh2pc/emp-sh2pc.h"
#include "core/joint_noise_generator.hpp"



int main(int argc, char** argv) {

    // 1. Get port and party information from user
    // do not completely understand this part but using it as black box for now
    int port, party;
    parse_party_and_port(argv, &party, &port);

    NetIO* io = new NetIO(party == ALICE ? nullptr : "127.0.0.1", port);
    setup_semi_honest(io, party);

    const int num_draws = 100;
    JointNoiseGenerator noise_generator(party);
    std:;vector<Integer> noise_vals = noise_generator.generate_noise(num_draws);
    for(int i = 0; i < num_draws; i++){
        std::cout << noise_vals[i].reveal<int>() << endl;
    }
    noise_generator.print_privacy_parameter();
    

    /*int num_bits_random = 10;
    int num_bits_noise = 4;

    // Generate the nonnegative noise magnitude
    // described by the Dwork distributed-noise construction
    //std::vector<int> p_bits = {1, 0, 1, 0, 0, 0, 0, 0};
    int R = 10; //scale parameter for Laplace Mechanism
    std::vector<emp::Bit> noise_bits;
    for(int i = 0; i < num_bits_noise; i++){
    
        double p =1.0 / (1.0 + std::exp(std::pow(2.0, i) / R));

        // Convert p into its public binary representation.
        std::vector<int> p_bits =probability_to_bits(p, num_bits_random);

        //convert both alice_bits and bob_bits to emp::Bit vectors and or them
        std::vector<emp::Bit> random_bits = gen_rand_secret_bits(party, num_bits_random);

        // Use the secret random bits to generate
        // a secret Bernoulli(p) bit.
        emp::Bit result =distributed_bernoulli(random_bits,p_bits);
        noise_bits.push_back(result);

    }
    //Flip secret bit to get sign

    int delta_2 = 0.2;
    //shift by predetermined mean that is over the bound derived from clipping and delta_2

    //compute delta_1 based on num_bits_random and num_bits_noise

    Integer noise_val = vectorToInteger(noise_bits);
    std::cout << "Noise generated: " << noise_val.reveal<int>() << endl;
    //print privacy guarantee epsilon = 1/R, delta_1 and delta_2*/

    

    io->flush();

    delete io;
    return 0;

}