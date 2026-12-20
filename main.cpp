#include "templet.hpp"
#include <iostream>

int main(int argc, char* argv[])
{   
    templet::cfg cfg(argc,argv);
    templet::env env(cfg);

    cfg.pool(10);// for a worker node, you can specify a certain number of threads in pool
    
    env([&](unsigned pid,templet::wal& wal) {
 
        const int SIZE = 200;

        std::vector<int> N;
        std::vector<int> NxN;

        templet::map map(wal);

        if(cfg.master() && pid==0){// in master 'process', initialization
            N.resize(SIZE); NxN.resize(SIZE);
            for(int i=0; i<SIZE; i++) N[i]=i+1;

            std::cout << "please, enter something to start processing:";
            std::string str; std::cin >> str;

            map.init(SIZE);
            std::cout << "master is waiting for results..." << std::endl;
        }
        
        map(
            [&](unsigned size){// in worker 'processes'
                N.resize(SIZE); NxN.resize(SIZE);        
            },
            [&](unsigned iter){ // in worker 'processes'
                NxN[iter] = N[iter] * N[iter];
                templet::env::delay(1.0);//simulating workload
            },
            [&](unsigned iter, std::ostream& out, bool mapped) {
                if(!mapped) out << N[iter]; // in master 'process' 
                else out << NxN[iter];      // in worker 'processes' after each 'map'
            },
            [&](unsigned iter, std::istream& in, bool mapped) {
                if(!mapped) in >> N[iter];  // in worker 'processes' befor all 'map'
                else{ in >> NxN[iter];      // in master 'process'
                    std::cout<<N[iter]<<"*"<<N[iter]<<"="<<NxN[iter]<<std::endl;
                }
            }
        );

        if(cfg.master() && pid==0){// in master 'process', verification of results
            for(int i=0; i<SIZE; i++){
                if(NxN[i] != N[i] * N[i]){
                    std::cout << "error: NxN["<<"i"<<"] != N["<<i<<"] * N["<<i<<"]";
                    exit(EXIT_FAILURE);
                }
            }
            std::cout << "success: NxN[i] == N[i] * N[i] for i=0.."<<SIZE-1<<std::endl;
        }
    });
    return EXIT_SUCCESS;
 }
