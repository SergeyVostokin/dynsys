#pragma once

/*--------------------------------------------------------------------------*/
/*  Copyright 2026 Sergei Vostokin                                          */
/*--------------------------------------------------------------------------*/

#include <functional>
#include <istream>
#include <ostream>
#include <mutex>
#include <cstdio>
#include <cstdlib>
#include <cassert>
#include <chrono>
#include <thread>
#include <atomic>
#include <iostream>
#include <map>

#if (__cplusplus>=201703L)
#include <filesystem>
#endif

#include "httplib.h"

const double POLLING_INTERVAL = 0.1;//seconds

namespace templet {

    class wal {
    public:
        virtual ~wal() {}
        virtual void write(unsigned& index, unsigned tag, const std::string& blob) = 0;
        virtual bool read(unsigned index, unsigned& tag, std::string& blob) = 0;
    };

    class memwal :public wal {
    public:
        virtual ~memwal() override {}
        void write(unsigned& index, unsigned tag, const std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut);
            _log.push_back(std::pair<unsigned, std::string>(tag, blob));
            index = (unsigned)(_log.size() - 1);
        }
        bool read(unsigned index, unsigned& tag, std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut);
            if (index < _log.size()) { tag = _log[index].first; blob = _log[index].second; return true; }
            return false;
        }
    private:
        std::vector<std::pair<unsigned, std::string>> _log;
        std::mutex _mut;
    };

    class filewal :public wal {
    public:
        filewal(const std::string&file):filewal(file,true,true){}
        filewal(const std::string&file,bool resume,bool lazy):
            _file(file),_resume(resume),_lazy(lazy),_hfile(NULL){

            if(!_resume){ // new calcs         
                _hfile = fopen(_file.c_str(), "rb");
                
                if(_hfile) { std::cerr << "the file '" << _file
                    << "' already exists; data loss is possible"; fclose(_hfile);
                    exit(EXIT_FAILURE);
                }
            }
            else{ // resume calcs
                _hfile = fopen(_file.c_str(), "rb");

                if(!_hfile){ std::cerr << "cannot open the file '" << _file
                    << "' for reading"; 
                    exit(EXIT_FAILURE);
                }
                
                unsigned ubuf[3]; //index,tag,blob size
                std::string blob;
                size_t ret_code;
    
                for(;;){
                    ret_code = fread(ubuf, 1, sizeof(ubuf), _hfile);
                    if(ret_code==0) break;
                    
                    if(ret_code!=sizeof(ubuf)){ 
                        std::cerr << "record corrupted in file '" << _file <<"'";exit(EXIT_FAILURE);}
                    if(ubuf[2]>blob.max_size()){
                        std::cerr << "bad blob size in file '" << _file <<"'";exit(EXIT_FAILURE);}
                    if(ubuf[0]!=_log.size()){
                        std::cerr << "bad index in file '" << _file <<"'";exit(EXIT_FAILURE);}
    
                    blob.resize(ubuf[2]);//size
    
                    ret_code = fread((void*)blob.c_str(), sizeof(char), ubuf[2], _hfile);//blob
                    if(ret_code!=ubuf[2]){
                        std::cerr << "record corrupted in file '" << _file <<"'";exit(EXIT_FAILURE);}
    
                    _log.push_back(std::pair<unsigned, std::string>(ubuf[1], blob));//tag,blob
                }
                fclose(_hfile);
            }
            _hfile = fopen(_file.c_str(), "ab");

            if(!_hfile){ std::cerr << "cannot open the file '" << _file
                << "' for appending"; 
                exit(EXIT_FAILURE);
            }
        }
        virtual ~filewal() override {fclose(_hfile);}

        void write(unsigned& index, unsigned tag, const std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut);
            _log.push_back(std::pair<unsigned, std::string>(tag, blob));
            index = (unsigned)(_log.size() - 1);

            size_t ret_code;
            unsigned ubuf[3];//index,tag,blob size
            
            ubuf[0] = _log.size()-1; //index
            ubuf[1] = tag;   //tag
            ubuf[2] = blob.size(); //blob size

            ret_code = fwrite(ubuf, sizeof ubuf[0], 3, _hfile);
            if(ret_code !=3){ std::cerr << "error write to file '" << _file <<"'";exit(EXIT_FAILURE);}

            ret_code = fwrite(blob.c_str(), sizeof(char), ubuf[2], _hfile);
            if(ret_code != ubuf[2]){ std::cerr << "error write to file '" << _file <<"'";exit(EXIT_FAILURE);}
            
            if(!_lazy) fflush(_hfile);
        }
        bool read(unsigned index, unsigned& tag, std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut);
            if (index < _log.size()) { tag = _log[index].first; blob = _log[index].second; return true; }
            return false;
        }
    private:
        std::vector<std::pair<unsigned, std::string>> _log;
        std::mutex _mut;
    private:
        std::string _file;
        FILE* _hfile;
        bool _resume;
        bool _lazy;
    };

    //   HTTP server that exposes a wal:
    //   GET  /                            -> 200, body = "Templet application is active.",
    //                                             header Content-Type: text/plain
    //   POST /write?tag=N  (body = blob)  -> 200, body = index
    //   GET  /read?index=N                -> 200, body = blob, header X-Tag = tag
    //                                     -> 404  if there is no such index
    class stub{
    public:
        stub(wal*w,const std::string& host,int port):_wal(*w),_is_running(false){

           _svr.Get("/", [](const httplib::Request&, httplib::Response& res) {
                res.set_content("Templet application is active.", "text/plain");
            });

           _svr.Post("/write", [this](const httplib::Request& req, httplib::Response& res) {
                unsigned tag, index;
                try { tag = (unsigned)std::stoul(req.get_param_value("tag")); }
                catch (...) { res.status = 400; return; }
                _wal.write(index, tag, req.body);
                res.set_content(std::to_string(index), "text/plain");
            });
    
            _svr.Get("/read", [this](const httplib::Request& req, httplib::Response& res) {
                unsigned index, tag; std::string blob;
                try { index = (unsigned)std::stoul(req.get_param_value("index")); }
                catch (...) { res.status = 400; return; }
                if (!_wal.read(index, tag, blob)) { res.status = 404; return; }
                res.set_header("X-Tag", std::to_string(tag));
                res.set_content(blob, "application/octet-stream");
            });

            if (!_svr.bind_to_port(host, port)) {
                std::cerr << "cannot bind the server to host '" << host << "' port# " << port;
                exit(EXIT_FAILURE);
            }
        }
        ~stub(){ stop(); }
    public:
        void run(){
            _is_running = true;
            _thread = std::thread([this] { 
                if(!_svr.listen_after_bind()){
                    std::cerr << "unable to start listening after bind";
                    exit(EXIT_FAILURE);
                }
            });
            _svr.wait_until_ready();
        }
        void stop(){
            if(_is_running){
                _svr.stop();
                if (_thread.joinable()) _thread.join();
                _is_running = false;
            }
        }
    private:
        wal& _wal;
        httplib::Server _svr;
        std::thread _thread;
        bool _is_running;
    };

    // wal that forwards write() and read() to a remote stub over HTTP

    class proxy : public wal {
    public:
        proxy(const std::string& host,int port){
            _addr = host + ":" + std::to_string(port);
            _cli.reset(new httplib::Client(host, port));
            _cli->set_connection_timeout(5);
        }
    public:
        void write(unsigned& index, unsigned tag, const std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut); // one client is shared by all the tasks
            auto res = _cli->Post("/write?tag=" + std::to_string(tag), blob, "application/octet-stream");
            if (!res || res->status != 200) fail("write", res);
            index = (unsigned)std::stoul(res->body);            
        }
        bool read(unsigned index, unsigned& tag, std::string& blob) override {
            std::unique_lock<std::mutex> lock(_mut);
            auto res = _cli->Get("/read?index=" + std::to_string(index));
            if (res && res->status == 404) return false;
            if (!res || res->status != 200) fail("read", res);
            tag = (unsigned)std::stoul(res->get_header_value("X-Tag"));
            blob = res->body;
            return true;           
        }
    private:
        void fail(const char* op, const httplib::Result& res) {
            std::cerr << "error in " << op << " on '" << _addr << "': ";
            if (res) std::cerr << "HTTP status " << res->status;
            else std::cerr << httplib::to_string(res.error());
            exit(EXIT_FAILURE);
        }
    private:
        std::string _addr;
        std::unique_ptr<httplib::Client> _cli;
        std::mutex _mut;
    };

	class walfix {
    public:
        void operator()(const char walfilename[],bool fix=true){
            _valid = false; _fixed = false;
            _size = 0; _first = 0;
            
            size_t ret_code;
            long last_valid_pos;
            unsigned current_index;
            
			unsigned ubuf[3];//index,tag,blob size
            std::string blob;

            FILE*file = fopen(walfilename, "rb");            
            if(!file){ fclose(file); return;}
                
            ret_code = fread(ubuf, 1, sizeof(ubuf), file);
            if(ret_code!=sizeof(ubuf)){ fclose(file); return;}
            if(ubuf[2]>blob.max_size()){ fclose(file); return;}
            
            blob.resize(ubuf[2]);//size
            
            ret_code = fread((void*)blob.c_str(), sizeof(char), ubuf[2], file);//blob
            if(ret_code!=ubuf[2]){ fclose(file); return;}

            last_valid_pos = ftell(file);
            _size = 1;
            _first = ubuf[0];
            current_index = _first + 1;
            
            for(;;){
    			ret_code = fread(ubuf, 1, sizeof(ubuf), file);

                if(ret_code==0 && feof(file)){ _valid=true; break;}
                
                if(ret_code!=sizeof(ubuf)) break;
                if(ubuf[2]>blob.max_size()) break;
                if(ubuf[0]!=current_index) break;
                
                blob.resize(ubuf[2]);//size
                
                ret_code = fread((void*)blob.c_str(), sizeof(char), ubuf[2], file);//blob
                if(ret_code!=ubuf[2]) break;
                
                last_valid_pos = ftell(file);
                _size++;
                current_index++;
            }
            fclose(file);
            
            if(_valid) return;

#if (__cplusplus>=201703L)
            if(fix){     
                std::filesystem::resize_file(walfilename, last_valid_pos);
                _fixed = true;
            }
#endif
        }
        void operator()(const std::string& walfilename,bool fix=true){
            operator()(walfilename.c_str(),fix);
        }
    public:
        bool valid(){return _valid;}
        bool fixed(){return _fixed;}
    public:
        unsigned size(){return ((_valid||_fixed)?_size:0);}
        unsigned first(){return ((_valid||_fixed)?_first:0);}
        unsigned last(){return ((_valid||_fixed)?_first+_size-1:0);}
    private:
        bool _valid=false;
        bool _fixed=false;
        unsigned _size;
        unsigned _first;
    };

    class cfg{
    friend class env;
    public:
        cfg(int argc, char* argv[]){
            file(std::string("wal.dat"));

            if(argc==1 || argc==2){
                std::ifstream wal("wal.dat");
                if(wal){
                    wal.close();
                    resume(true);
                    templet::walfix walfix;
                    walfix("wal.dat",true);
                    if(!(walfix.valid()||walfix.fixed())){
                        std::cout << "error: cannot fix 'wal.dat'";
                        exit(EXIT_FAILURE);
                    }
                }
            }
            
            if(argc==1){ // local
                _master = true;    
            }
            else if(argc==2){// server 
                _master = true;
                srv(std::string("0.0.0.0"),static_cast<int>(std::stoul(argv[1])));
                pool(1);// the master node has no worker threads
            }
            else if(argc==3){// client
                _master = false;
                cli(std::string(argv[1]),static_cast<int>(std::stoul(argv[2])));
            }
            else{
                std::cout << "error: too many arguments";
                exit(EXIT_FAILURE);
            }
        }
        bool master(){return _master;}
    public:
        void srv(const std::string& h,int p){_srv=true;_host=h;_port=p;}
        void srv(bool s=true){_srv=s;}
        void cli(const std::string& h,int p=51717){_cli=true;_host=h;_port=p;}
        void cli(bool c=true){_cli=c;}
        void pool(unsigned size){_pool=size;}
        void file(const std::string& f){_file=f;_mem=false;}
        void file(bool f){_mem = !f;}
        void resume(bool r=true){_resume=r;}
        void lazy(bool l=true){_lazy=l;}
    private:
        bool _master=true;
    private:
        bool _mem=true;
        bool _srv=false;
        bool _cli=false;
        std::string _host="127.0.0.1";
        int _port=51717;
        unsigned _pool=0;//default pool size
        std::string _file="wal.dat";
        bool _resume=false;
        bool _lazy=true;
    };    

    class env{
    public:
        env(cfg&c):_cfg(c){}
        ~env(){ close(); }
    public:
        inline void operator()(std::function<void(unsigned taskID,wal&)>task){env::run(task);}
        void run(std::function<void(unsigned taskID,wal&)> task){
            if(_cfg._srv){
                _srv_wal  = _cfg._mem ? static_cast<wal*>(new memwal) : 
                                        static_cast<wal*>(new filewal(_cfg._file,_cfg._resume,_cfg._lazy));
                _srv_stub = new stub(_srv_wal,_cfg._host,_cfg._port);
                _srv_stub->run();
            }
            else{
                _srv_wal  = nullptr;
                _srv_stub = nullptr;
            }
            
            _cli_wal = _cfg._cli ? new proxy(_cfg._host,_cfg._port) : nullptr;
            _cli_wal = (!_cfg._cli && !_cfg._srv)?
                (_cfg._mem ? static_cast<wal*>(new memwal) : 
                             static_cast<wal*>(new filewal(_cfg._file,_cfg._resume,_cfg._lazy))) : 
                _cli_wal;
            
            if(_cfg._srv && !_cfg._cli) run_clients(_srv_wal,task);
            else run_clients(_cli_wal,task);
            
            if(_cfg._srv) _srv_stub->stop();
            close();
        }
    private:
        inline void run_clients(wal*log,std::function<void(unsigned taskID,wal&)> task){
            _beg=std::chrono::high_resolution_clock::now();       
            if(_cfg._pool==1)
                 task(0,*log);
            else{
                std::vector<std::thread> threads(
                        _cfg._pool==0 ? std::thread::hardware_concurrency() : _cfg._pool);
                std::atomic_int _taskID = 0;
                for (auto& t : threads) t = std::thread([&]{task(_taskID++,*log);}); 
                for (auto& t : threads) t.join();
            }
            _end=std::chrono::high_resolution_clock::now();
        }
        void close(){
            if(_cli_wal) {delete _cli_wal; _cli_wal = nullptr;} 
            if(_srv_wal) {delete _srv_wal; _srv_wal = nullptr;}
            if(_srv_stub){delete _srv_stub;_srv_stub= nullptr;}
        }    
    public:
        static void delay(double seconds){std::this_thread::sleep_for(std::chrono::duration<double>(seconds));}
    private:
        std::chrono::time_point<std::chrono::high_resolution_clock> _beg, _end;    
    private:
        cfg& _cfg;
        wal* _srv_wal=nullptr;
        stub*_srv_stub=nullptr;
        wal* _cli_wal=nullptr;
    };

    class glob;

	class glowal :public wal {
    friend class glob;
    private:
		glowal(const char filename[], bool lazy = true) :glowal(std::string(filename), lazy) {}
		glowal(const std::string& filename, bool lazy = true) :
			_current_index(0), _cashed_write(false), _filename(filename), _lazy(lazy) {
			_file = fopen(_filename.c_str(), "rb");
			if (!_file) {
				_file = fopen(_filename.c_str(), "ab");
				assert(_file && "filewal: cannot open log file");
				_initial_read = false;
			}
			else
				_initial_read = true;
		}
        glowal() :  _file(NULL){}
	   ~glowal() { if(_file) fclose(_file); }
    private:
		void write(unsigned& index, unsigned tag, const std::string& blob) override {
			assert(!_initial_read && "filewal: access pattern violated");

			size_t ret_code;
			unsigned ubuf[3];//index,tag,blob size

			ubuf[0] = _current_index; //index
			ubuf[1] = tag;   //tag
			ubuf[2] = blob.size(); //blob size

			ret_code = fwrite(ubuf, sizeof(ubuf), 1, _file);
			assert(ret_code == 1 && "filewal: write error");

			ret_code = fwrite(blob.c_str(), sizeof(char), ubuf[2], _file);
			assert(ret_code == ubuf[2] && "filewal: write error");

			if (!_lazy) fflush(_file);

			_cashed_tag = tag; _cashed_blob = blob; _cashed_write = true;
			index = _current_index; _current_index++;
		}
		bool read(unsigned index, unsigned& tag, std::string& blob) override {
			if (_initial_read) {
				assert(index == _current_index && "filewal: access pattern violated");

				size_t ret_code;
				unsigned ubuf[3];//index,tag,blob size

				ret_code = fread(ubuf, 1, sizeof(ubuf), _file);

				if (ret_code == 0 && feof(_file)) {
					fclose(_file);
					_file = fopen(_filename.c_str(), "ab");
					assert(_file && "filewal: cannot open log file");
					_initial_read = false;
					return false;
				}

				assert(ret_code == sizeof(ubuf) && "filewal: read error");
				assert(ubuf[0] == _current_index && "filewal: integrity is compromised");

				tag = ubuf[1];//tag
				blob.resize(ubuf[2]);//size

				ret_code = fread((void*)blob.c_str(), sizeof(char), ubuf[2], _file);//blob
				assert(ret_code == ubuf[2] && "filewal: read error");

				_current_index++;
				return true;
			}
			else {// !_initial_read (write)
				assert((index == _current_index || index == _current_index - 1)
					&& "filewal: access pattern violated");

				if (index == _current_index - 1 && _cashed_write) {
					tag = _cashed_tag; blob = _cashed_blob;
					return true;
				}
				return false;
			}
		}
    private:
		FILE*_file;
		std::string _filename;
		bool _initial_read;
		unsigned _current_index;
		bool _cashed_write;
		unsigned _cashed_tag;
		std::string _cashed_blob;
		bool _lazy;
	};

	class glob {
	public:
		glob(wal&w) :_wal(w), _wal_index(0), _is_init(false) {}
    public:
        glob(const std::string& filename, bool lazy = true) :
            _glowal(filename,lazy), _wal(_glowal), _wal_index(0), _is_init(false) {}
        glob(const char filename[], bool lazy = true) :
            _glowal(filename,lazy), _wal(_glowal), _wal_index(0), _is_init(false) {}
    public:
        void init() { _is_init = true; on_init(); _is_init = false; update(); }
	protected:
		virtual void on_init() = 0;
	public:
		void update(
			unsigned id,
			std::function<void(std::ostream&)> save,
			std::function<void(std::istream&, std::ostream&)> update,
			std::function<void(std::istream&)> load = [](std::istream&) {}
		) {
			if (_is_init)
				_updaters[id] = update;
			else {
				std::unique_lock<std::mutex> lock(_mut);

				std::ostringstream out; unsigned index;
				save(out); _wal.write(index, id, out.str()); out.clear();

				unsigned tag; std::string blob;
				for (; _wal_index < index && _wal.read(_wal_index, tag, blob); _wal_index++) {
					auto& updater = _updaters[tag];
					{
						std::istringstream in(blob);
						updater(in, out); out.clear();
					}
				}
				_wal.read(_wal_index, tag, blob); _wal_index++;
				{
					auto& updater = _updaters[tag];
					std::istringstream in(blob); std::stringstream out;
					updater(in, out); load(out);
				}
			}
		}
		inline void update(
			unsigned id,
			std::function<void(std::istream&, std::ostream&)> update,
			std::function<void(std::istream&)> load = [](std::istream&) {}
		) {
			glob::update(id, [](std::ostream&) {}, update, load);
		}
		void update() {
			std::unique_lock<std::mutex> lock(_mut);

			unsigned tag; std::string blob;
			std::ostringstream out;

			for (; _wal.read(_wal_index, tag, blob); _wal_index++) {
				auto& updater = _updaters[tag];
				{
					std::istringstream in(blob);
					updater(in, out); out.clear();
				}
			}
		}
    private:
		wal& _wal;
		unsigned _wal_index;
		bool _is_init;
		std::map<unsigned, std::function<void(std::istream&, std::ostream&)>> _updaters;
		std::mutex _mut;
    private:
        glowal _glowal;
	};

    class map : public glob {
	public:
		map(wal&w): glob(w),_wal(w),_size(0),_master(false), 
			  _stage(INIT), _next(0), _inprocess(), _processed(0){}
		public:
		void init(unsigned size){
			_master=true;

			if(size==0){
				std::cerr << "nothing to map, size=0";
                exit(EXIT_FAILURE);
			}

			unsigned index, tag; std::string blob;
			if(_wal.read(0, tag, blob))return;
		
			std::ostringstream out; out << size;
			_wal.write(index,__set_size,out.str());

			if(index!=0) { 
				std::cerr << "failed to initialize: map size duplicated";
                exit(EXIT_FAILURE);
            }
		}
        inline void operator()(
			std::function<void(unsigned size)> init,
			std::function<void(unsigned iter)> map,
			std::function<void(unsigned iter, std::ostream&, bool mapped)> save
			= [](unsigned, std::ostream&, bool) {},
			std::function<void(unsigned iter, std::istream&, bool mapped)> load
			= [](unsigned, std::istream&, bool) {}
        ){ map::run(init,map,save,load); }
		void run(
			std::function<void(unsigned size)> init,
			std::function<void(unsigned iter)> map,
			std::function<void(unsigned iter, std::ostream&, bool mapped)> save
			= [](unsigned, std::ostream&, bool) {},
			std::function<void(unsigned iter, std::istream&, bool mapped)> load
			= [](unsigned, std::istream&, bool) {}
		){
			unsigned index, tag; std::string blob;

			while(_size==0){
				if(_wal.read(0, tag, blob)){
					if(tag!=__set_size){
						std::cerr << "bag WAL: cannot find map size";
                		exit(EXIT_FAILURE);
					}
					std::istringstream in(blob);
					in >> _size;
					
					if(_size==0){
						std::cerr << "bad WAL: wrong map size==0";
                		exit(EXIT_FAILURE);
					}
				}
				else
					templet::env::delay(POLLING_INTERVAL);
			}

			if(!_master) init(_size);

			_load = load;
			glob::init();

			if(_master){
				while(_stage==INIT){
					std::ostringstream out;
					save(_next,out,false);
					_write_unmapped(_next,out.str());
				}
				//_stage==MAP
				while(_stage!=READY){
					templet::env::delay(POLLING_INTERVAL);
					update();
				}
			}
			else{//worker
				while(_stage==INIT){
					templet::env::delay(POLLING_INTERVAL);
					update();
				}
				//_stage==MAP
				while(_stage!=READY){
					unsigned iter;
					if(_get_to_map(iter)){
						map(iter);
						
						std::ostringstream out;
						save(iter,out,true);
						_write_mapped(iter,out.str());
					}
				}
			}
			// _stage==READY
		}
	private:
		void _set_size(){
			update(
				__set_size,
				[](std::istream&, std::ostream&){}
			);
		}
		bool _get_to_map(unsigned& iter){
			bool result;
			update(
				__get_to_map,
				[this](std::istream&,std::ostream&out) {
					if(_stage==INIT){
						std::cerr << "_get_to_map error: _stage==INIT";
                		exit(EXIT_FAILURE);
					}
					if(_next==_size){
						if(_inprocess.empty()){out << 0 << ' ' << false; return;}
						
						unsigned iter=_inprocess.front();
						_inprocess.pop_front();
						_inprocess.push_back(iter);
						
						{ out << iter << ' ' << true;}
					}
					else{
						unsigned iter=_next++;
						_inprocess.push_back(iter);
						{ out << iter << ' ' << true;}
					} 
				},
				[&](std::istream&in){ 
					in >> iter >> result; 
				}	
			);
			return result;
		}
		void _write_unmapped(unsigned iter,const std::string& str){
			update(
				__write_unmapped,
				[&](std::ostream&out){
					out << iter << ' ' << str;
				},
				[this](std::istream&in, std::ostream&){
					if(_stage!=INIT){
						std::cerr << "_write_unmapped error: _stage!=INIT";
                		exit(EXIT_FAILURE);
					}
					unsigned iter;
					in >> iter; if(!_master)_load(iter,in,false);

					if(_next!=iter){
						std::cerr << "_write_unmapped error: _next!=iter";
                		exit(EXIT_FAILURE);
					}
					_next=iter+1;

					if(_next==_size){
						_next = 0;
						_stage = MAP;
					}
				}
			);
		}
		void _write_mapped(unsigned iter,const std::string& str){
			update(
				__write_mapped,
				[&](std::ostream&out){
					out << iter << ' ' << str;
				},
				[this](std::istream&in, std::ostream&){
					unsigned iter; in >> iter; 
					
					auto it = std::find(_inprocess.begin(),_inprocess.end(),iter);
					if(it!=_inprocess.end() && *it==iter){
						_inprocess.erase(it);
						if(_master)_load(iter,in,true);
						_processed++;
					}
					
					if(_processed==_size){
						if(!_inprocess.empty()){
							std::cerr << "_write_mapped error: _processed==_size, but !_inprocess.empty()";
							exit(EXIT_FAILURE);
						}
						_stage=READY;
					}
				}
			);
		}
	private:
		enum { __set_size=0, __write_unmapped=1, __get_to_map=2,  __write_mapped=3 };
		void on_init() override {
			_set_size();  
			unsigned it; _get_to_map(it);
			std::string str; _write_unmapped(0,str); _write_mapped(0,str);
		}
	private:
		std::function<void(unsigned iter, std::istream&, bool mapped)> _load;
	private:
		wal& _wal;
		unsigned _size;
		bool _master;
	private:
		enum {INIT,MAP,READY} _stage;
		unsigned _next;
		std::deque<unsigned> _inprocess;
		unsigned _processed;
	};
}
